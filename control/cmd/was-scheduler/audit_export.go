package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"time"

	"github.com/urfave/cli/v2"
)

const maxAuditPage = 500

type auditEvent struct {
	id        int64
	Reference string  `json:"audit_id"`
	Started   int64   `json:"started_ns"`
	Finished  *int64  `json:"finished_ns"`
	Proxy     string  `json:"proxy"`
	Caller    string  `json:"caller"`
	Action    action  `json:"action"`
	Worker    *string `json:"worker"`
	Function  *string `json:"function"`
	Status    *int    `json:"status"`
	Outcome   string  `json:"outcome"`
}

type auditPage struct {
	Stream      string `json:"stream"`
	Scanned     int    `json:"scanned"`
	Exported    int    `json:"exported"`
	Pruned      int    `json:"pruned"`
	NextAfterID int64  `json:"next_after_id"`
	HasMore     bool   `json:"has_more"`
}

type exportOptions struct {
	stream, before string
	after          int64
	limit          int
	prune          bool
}

func auditExportCommand() *cli.Command {
	return &cli.Command{
		Name: "audit-export", Usage: "Export a bounded page of a local proxy journal to a new private JSONL file",
		ArgsUsage: "DATABASE OUTPUT.jsonl",
		Flags: []cli.Flag{
			&cli.StringFlag{Name: "stream", Required: true, Usage: "changes or reads"},
			&cli.StringFlag{Name: "before", Usage: "only finalized records before this RFC3339 timestamp"},
			&cli.Int64Flag{Name: "after-id", Usage: "scan after this numeric ID within the stream"},
			&cli.IntFlag{Name: "limit", Value: maxAuditPage, Usage: "maximum records to scan (1..500)"},
			&cli.BoolFlag{Name: "prune", Usage: "remove exported finalized records after durable publication (requires --before)"},
		},
		Action: func(c *cli.Context) error {
			if c.NArg() != 2 {
				return errors.New("expected DATABASE OUTPUT.jsonl")
			}
			options := exportOptions{
				stream: c.String("stream"), before: c.String("before"), after: c.Int64("after-id"),
				limit: c.Int("limit"), prune: c.Bool("prune"),
			}
			page, err := options.export(c.Context, c.Args().Get(0), c.Args().Get(1))
			if err != nil {
				return err
			}
			return json.NewEncoder(c.App.Writer).Encode(page)
		},
	}
}

func (o exportOptions) export(ctx context.Context, path, output string) (auditPage, error) {
	page := auditPage{Stream: o.stream, NextAfterID: o.after}
	if (o.stream != "reads" && o.stream != "changes") || o.limit < 1 || o.limit > maxAuditPage || o.after < 0 {
		return page, errors.New("expected --stream reads or changes, --limit 1..500 and nonnegative --after-id")
	}
	if o.prune && o.before == "" {
		return page, errors.New("--prune requires --before")
	}
	var cutoff time.Time
	if o.before != "" {
		var err error
		cutoff, err = time.Parse(time.RFC3339Nano, o.before)
		if err != nil || cutoff.Before(time.Unix(0, 0)) || cutoff.After(time.Now()) {
			return page, errors.New("--before requires an RFC3339 timestamp between the Unix epoch and now")
		}
	}
	if err := privateDirectory(output); err != nil {
		return page, fmt.Errorf("audit export: %w", err)
	}
	// SQLite can create or remove sidecars even if these names do not
	// currently exist. Never publish an archive under a reserved name.
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if strings.EqualFold(filepath.Base(output), filepath.Base(path)+suffix) {
			return page, errors.New("output name conflicts with SQLite sidecars")
		}
	}
	access := journalRead
	if o.prune {
		access = journalPrune
	}
	db, err := journalDB(path, access)
	if err != nil {
		return page, err
	}
	defer db.Close()
	if o.prune && o.stream == "changes" {
		var legacy bool
		if err := db.QueryRowContext(ctx, legacyChanges).Scan(&legacy); err != nil {
			return page, err
		}
		if legacy {
			return page, errors.New("start the updated proxy once to upgrade change IDs before pruning")
		}
	}
	// Bound the scan itself, even when most records are still in flight
	// or too recent. Close the WAL snapshot before any filesystem I/O.
	events, err := o.read(ctx, db, "WHERE id > ? ORDER BY id LIMIT ?", o.after, o.limit+1)
	if err != nil {
		return page, err
	}
	if len(events) > o.limit {
		page.HasMore = true
		events = events[:o.limit]
	}
	page.Scanned = len(events)
	selected := events[:0]
	for _, e := range events {
		page.NextAfterID = e.id
		if !cutoff.IsZero() && !e.finalBefore(cutoff.UnixNano()) {
			continue
		}
		selected = append(selected, e)
	}
	if len(selected) == 0 {
		return page, nil
	}
	if err := publishAudit(output, selected); err != nil {
		return page, err
	}
	page.Exported = len(selected)
	if o.prune {
		if err := o.remove(ctx, db, selected); err != nil {
			return page, fmt.Errorf("archive published, check journal before retrying cleanup: %w", err)
		}
		page.Pruned = len(selected)
	}
	return page, nil
}

func (e auditEvent) finalBefore(ns int64) bool {
	// Denials have no dispatch and hence no separate finish. Preserve
	// everything else with a missing result, including after a crash.
	if e.Started >= ns {
		return false
	}
	if e.Finished == nil {
		return e.Outcome == "denied"
	}
	return *e.Finished < ns
}

type auditQuery interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func (o exportOptions) read(ctx context.Context, db auditQuery, clause string, args ...any) ([]auditEvent, error) {
	view := "audit_events"
	if o.stream == "reads" {
		view = "audit_reads"
	}
	rows, err := db.QueryContext(ctx, `SELECT id,started_ns,finished_ns,proxy,caller,action,worker,function,status,outcome FROM `+view+" "+clause, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var records []auditEvent
	for rows.Next() {
		var e auditEvent
		if err := rows.Scan(&e.id, &e.Started, &e.Finished, &e.Proxy, &e.Caller, &e.Action, &e.Worker, &e.Function, &e.Status, &e.Outcome); err != nil {
			return nil, err
		}
		e.Reference = auditReference(e.id, e.Action)
		records = append(records, e)
	}
	return records, rows.Err()
}

// Write, sync, then link into place without replacing an earlier export.
// A crash can leave a duplicate copy. Never prune on a publication failure.
func publishAudit(path string, records []auditEvent) error {
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	file, err := os.CreateTemp(dir.Name(), ".was-audit-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	buf := bufio.NewWriter(file)
	encoder := json.NewEncoder(buf)
	for _, e := range records {
		if err = encoder.Encode(e); err != nil {
			break
		}
	}
	if err == nil {
		err = buf.Flush()
	}
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Link(file.Name(), path); err != nil {
		return err
	}
	return dir.Sync()
}

// Hold a write reservation only while comparing and removing this exact
// page. A late result, competing cleanup or error rolls the whole page back.
func (o exportOptions) remove(ctx context.Context, db *sql.DB, records []auditEvent) error {
	ids := make([]any, len(records))
	for i, e := range records {
		ids[i] = e.id
	}
	filter := " WHERE id IN (?" + strings.Repeat(",?", len(ids)-1) + ")"
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	current, err := o.read(ctx, tx, filter+" ORDER BY id", ids...)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(current, records) {
		return errors.New("audit page changed during export")
	}
	table := "audit_reads"
	if o.stream == "changes" {
		if _, err := tx.ExecContext(ctx, "DELETE FROM results"+filter, ids...); err != nil {
			return err
		}
		table = "decisions"
	}
	result, err := tx.ExecContext(ctx, "DELETE FROM "+table+filter, ids...)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n != int64(len(records)) {
		return errors.New("incomplete audit removal")
	}
	return tx.Commit()
}
