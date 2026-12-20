package connector

import (
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"syscall"

	_ "github.com/mattn/go-sqlite3"
)

// A live event owns one slot, including while it is in flight or dead.
// Completion releases the payload and keeps a bounded deduplication receipt.
// Retain by completion order so a late redrive gets a full receipt lifetime.
const webhookSchema = `
CREATE TABLE queue (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),
 version INTEGER NOT NULL, target TEXT NOT NULL, function TEXT NOT NULL,
 abi TEXT NOT NULL, source TEXT NOT NULL, topic TEXT NOT NULL,
 active INTEGER NOT NULL DEFAULT 0 CHECK(active >= 0),
 completed INTEGER NOT NULL DEFAULT 0
) STRICT;
CREATE TABLE events (
 seq INTEGER PRIMARY KEY AUTOINCREMENT,
 topic TEXT NOT NULL, id TEXT NOT NULL, digest BLOB NOT NULL,
 payload BLOB, trace TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('queued','in_flight','dead','acked','discarded')),
 attempt INTEGER NOT NULL DEFAULT 0, reason TEXT NOT NULL DEFAULT '',
 finished INTEGER UNIQUE,
 UNIQUE(topic,id),
 CHECK((state IN ('acked','discarded')) = (finished IS NOT NULL)),
 CHECK((payload IS NULL) = (finished IS NOT NULL))
) STRICT;
CREATE INDEX by_state ON events(state,seq);
CREATE TRIGGER admitted AFTER INSERT ON events BEGIN
 UPDATE queue SET active=active+1;
END;
CREATE TRIGGER settled AFTER UPDATE OF finished ON events WHEN NEW.finished IS NOT NULL BEGIN
 UPDATE queue SET active=active-1, completed=NEW.finished;
 DELETE FROM events WHERE finished=NEW.finished-4096;
END;`

// The lock covers schema checks, crash recovery and the entire dispatch
// lifetime. SQLite transactions alone cannot fence a second live dispatcher.
func (q *WebhookQueue) open(cfg Config) error {
	dir := q.opts.Directory
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir {
		return errors.New("queue-dir requires a clean absolute path")
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode().Perm() != 0700 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return errors.New("queue-dir must be a private directory owned by the connector user (0700)")
	}
	q.lock, err = os.Open(dir)
	if err != nil {
		return err
	}
	if err = syscall.Flock(int(q.lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("cannot exclusively lock queue-dir: %w", err)
	}

	const name = "webhooks.sqlite3"
	path := filepath.Join(dir, name)
	files, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	fresh := len(files) == 0
	if fresh {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
	} else {
		for _, file := range files {
			switch file.Name() {
			case name, name + "-shm", name + "-wal", name + "-journal":
			default:
				return errors.New("queue-dir must be dedicated to one webhook queue")
			}
			st, err := file.Info()
			if err != nil {
				return err
			}
			stat := st.Sys().(*syscall.Stat_t)
			if !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || stat.Uid != uint32(os.Geteuid()) || stat.Nlink != 1 {
				return errors.New("expected private regular queue files")
			}
		}
	}
	dsn := url.URL{Scheme: "file", Path: path,
		RawQuery: "mode=rw&_busy_timeout=500&_journal_mode=WAL&_synchronous=FULL&_txlock=immediate"}
	q.db, err = sql.Open("sqlite3", dsn.String())
	if err != nil {
		return err
	}
	q.db.SetMaxOpenConns(1)
	tx, err := q.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	route := []any{cfg.Target, cfg.Function, cfg.ABI, cfg.EventSource, q.opts.Topic}
	if fresh {
		if _, err := tx.Exec(webhookSchema); err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT INTO queue(singleton,version,target,function,abi,source,topic)
 VALUES(1,1,?,?,?,?,?)`, route...); err != nil {
			return err
		}
	}
	var active, actual int
	err = tx.QueryRow(`SELECT active,(SELECT count(*) FROM events WHERE finished IS NULL)
 FROM queue WHERE version=1 AND target=? AND function=? AND abi=? AND source=? AND topic=?`, route...).Scan(&active, &actual)
	if errors.Is(err, sql.ErrNoRows) {
		return errors.New("queue version, target, function, ABI, event source or topic mismatch")
	}
	if err != nil {
		return err
	}
	if active != actual || active > q.opts.Capacity {
		return fmt.Errorf("queue contains %d live events, recorded %d, capacity %d", actual, active, q.opts.Capacity)
	}
	// The crash may have happened after the effect and before the ack.
	// Only a human with knowledge of the effect can safely retry this row.
	if _, err := tx.Exec(`UPDATE events SET state='dead',
 reason='connector stopped during delivery, outcome unknown' WHERE state='in_flight'`); err != nil {
		return err
	}
	return tx.Commit()
}

func (q *WebhookQueue) Close() error {
	var err error
	if q.db != nil {
		err = q.db.Close()
	}
	if q.lock != nil {
		err = errors.Join(err, q.lock.Close())
	}
	return err
}
