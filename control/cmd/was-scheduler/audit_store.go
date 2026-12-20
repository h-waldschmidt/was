package main

import (
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"

	_ "github.com/mattn/go-sqlite3"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// Decisions and results are separate commits. A crash or failed result write
// leaves an explicit unknown outcome. No operation is replayed on startup.
const auditSchema = `
CREATE TABLE IF NOT EXISTS decisions (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 started_ns INTEGER NOT NULL,
 proxy TEXT NOT NULL, caller TEXT NOT NULL,
 action TEXT NOT NULL CHECK(action IN ('deploy','delete')),
 worker TEXT, function TEXT, allowed INTEGER NOT NULL CHECK(allowed IN (0,1))
) STRICT;
CREATE TABLE IF NOT EXISTS results (
 id INTEGER PRIMARY KEY REFERENCES decisions(id),
 finished_ns INTEGER NOT NULL, status INTEGER NOT NULL,
 outcome TEXT NOT NULL CHECK(outcome IN ('applied','rejected','unknown'))
) STRICT;
CREATE VIEW IF NOT EXISTS audit_events AS
 SELECT d.id, started_ns, finished_ns, proxy, caller, action, worker, function,
 CASE WHEN allowed=0 THEN 403 ELSE status END AS status,
 CASE WHEN allowed=0 THEN 'denied' ELSE coalesce(outcome,'unknown') END AS outcome
 FROM decisions d LEFT JOIN results r ON d.id=r.id;
-- Read traffic has its own ID sequence and retention policy.
CREATE TABLE IF NOT EXISTS audit_reads (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 started_ns INTEGER NOT NULL, finished_ns INTEGER,
 proxy TEXT NOT NULL, caller TEXT NOT NULL,
 action TEXT NOT NULL CHECK(action IN ('jobs','traces')),
 worker TEXT, function TEXT, status INTEGER,
 outcome TEXT NOT NULL CHECK(outcome IN ('denied','read','rejected','unknown'))
) STRICT;`

const legacyChanges = `SELECT EXISTS(
 SELECT 1 FROM sqlite_schema WHERE type='table' AND name='decisions'
 AND instr(upper(sql),'AUTOINCREMENT')=0)`

// The original decisions table could recycle its last ID after pruning.
// Rebuild parent and child together, including unresolved decisions. Reads
// already used AUTOINCREMENT and can be much larger, so leave them in place.
func initializeJournal(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var upgrade bool
	if err := tx.QueryRow(legacyChanges).Scan(&upgrade); err != nil {
		return err
	}
	if upgrade {
		if _, err := tx.Exec(`
DROP VIEW audit_events;
ALTER TABLE decisions RENAME TO old_decisions;
ALTER TABLE results RENAME TO old_results;`); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(auditSchema); err != nil {
		return err
	}
	if upgrade {
		if _, err := tx.Exec(`
INSERT INTO decisions SELECT id,started_ns,proxy,caller,action,worker,function,allowed FROM old_decisions;
INSERT INTO results SELECT id,finished_ns,status,outcome FROM old_results;
DROP TABLE old_results;
DROP TABLE old_decisions;`); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func privateDirectory(path string) error {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return errors.New("expected a clean absolute path")
	}
	dir, err := os.Stat(filepath.Dir(path))
	if err != nil {
		return err
	}
	if !dir.IsDir() || dir.Mode().Perm()&0077 != 0 {
		return errors.New("expected a private parent directory (0700)")
	}
	return nil
}

type journalAccess int

const (
	journalRead journalAccess = iota
	journalPrune
	journalProxy
)

// Exporters only open existing journals. Avoid changing their schema or
// journaling mode and keep read snapshots independent of the proxy's writer.
func journalDB(path string, access journalAccess) (*sql.DB, error) {
	if err := privateDirectory(path); err != nil {
		return nil, fmt.Errorf("audit_db: %w", err)
	}
	st, err := os.Lstat(path)
	if access == journalProxy && os.IsNotExist(err) {
		file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err != nil {
			return nil, err
		}
		if err := file.Close(); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	} else if !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
		return nil, errors.New("audit_db must be a private regular file")
	}
	params := "mode=ro&_busy_timeout=500"
	if access == journalPrune || access == journalProxy {
		params = "mode=rw&_synchronous=FULL&_foreign_keys=on&_busy_timeout=500&_txlock=immediate"
	}
	if access == journalProxy {
		params += "&_journal_mode=WAL"
	}
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: params}
	db, err := sql.Open("sqlite3", dsn.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return db, nil
}

func openJournal(path string, proxy spiffeid.ID) (*journal, error) {
	db, err := journalDB(path, journalProxy)
	if err != nil {
		return nil, err
	}
	if err = initializeJournal(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("initialize audit journal: %w", err)
	}
	return &journal{db: db, proxy: proxy}, nil
}
