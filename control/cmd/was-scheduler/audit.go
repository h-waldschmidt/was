package main

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"was/control/internal/local"
)

type journal struct {
	db    *sql.DB
	proxy spiffeid.ID
}

func (j *journal) decide(r *http.Request, caller spiffeid.ID, op action, allowed bool) (int64, error) {
	worker, name := r.PathValue("worker"), r.PathValue("name")
	if !local.Valid("shm://" + worker) {
		worker = ""
	}
	if !validName.MatchString(name) {
		name = ""
	}
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	statement := `INSERT INTO decisions(started_ns,proxy,caller,action,worker,function,allowed)
 VALUES(?,?,?,?,?,?,?)`
	if op.isRead() {
		// Record only the authorized route's scope, never a job ID, response
		// payload, arbitrary path or request headers.
		statement = `INSERT INTO audit_reads(started_ns,proxy,caller,action,worker,function,status,outcome)
 VALUES(?,?,?,?,?,?,CASE WHEN ?7 THEN NULL ELSE 403 END,CASE WHEN ?7 THEN 'unknown' ELSE 'denied' END)`
	}
	row, err := j.db.ExecContext(ctx, statement, time.Now().UnixNano(), j.proxy.String(), caller.String(), op, worker, name, allowed)
	if err != nil {
		return 0, err
	}
	return row.LastInsertId()
}

func (j *journal) finish(id int64, op action, reply proxyReply) error {
	outcome := "unknown"
	switch {
	case reply.status == 200 || reply.status == 201:
		outcome = "applied"
	case reply.rejected || reply.status >= 400 && reply.status < 500:
		outcome = "rejected"
	}
	// Persist the observed result even when the caller has disconnected.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if op.isRead() {
		if outcome == "applied" {
			outcome = "read"
		}
		result, err := j.db.ExecContext(ctx, `UPDATE audit_reads SET finished_ns=?,status=?,outcome=?
 WHERE id=? AND action=? AND finished_ns IS NULL AND outcome='unknown'`,
			time.Now().UnixNano(), reply.status, outcome, id, op)
		if err != nil {
			return err
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			return errors.New("no pending read decision")
		}
		return nil
	}
	_, err := j.db.ExecContext(ctx, `INSERT INTO results(id,finished_ns,status,outcome) VALUES(?,?,?,?)`, id, time.Now().UnixNano(), reply.status, outcome)
	return err
}

func auditReference(id int64, op action) string {
	reference := strconv.FormatInt(id, 10)
	if op.isRead() {
		return "read-" + reference
	}
	return reference
}

func (s *scheduler) auditedRequest(w http.ResponseWriter, r *http.Request, caller spiffeid.ID, op action, allowed bool) {
	if s.audit == nil {
		if !allowed {
			http.Error(w, "operation forbidden", 403)
			return
		}
		http.Error(w, "audit unavailable", 503)
		return
	}
	id, err := s.audit.decide(r, caller, op, allowed)
	if err != nil {
		log.Printf("audit decision failed: %v", err)
		http.Error(w, "audit unavailable; request not dispatched", 503)
		return
	}
	reference := auditReference(id, op)
	w.Header().Set("Was-Audit-Id", reference)
	if !allowed {
		http.Error(w, "operation forbidden", 403)
		return
	}
	reply := s.workerReply(w, r)
	if err = s.audit.finish(id, op, reply); err != nil {
		log.Printf("audit result failed for %s: %v", reference, err)
		if op.isRead() {
			http.Error(w, "audit result unavailable", 502)
			return
		}
		http.Error(w, "audit result unavailable; check worker state before retrying", 502)
		return
	}
	reply.write(w)
}
