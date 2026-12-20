package main

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

var (
	auditProxy  = spiffeid.RequireFromString("spiffe://example.org/a/proxy")
	auditCaller = spiffeid.RequireFromString("spiffe://example.org/a/operator")
)

func auditPath(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(dir, "events #1.db")
}

func testJournal(t *testing.T, path string) *journal {
	t.Helper()
	j, err := openJournal(path, auditProxy)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { j.db.Close() })
	return j
}

func changeRequest() *http.Request {
	r := httptest.NewRequest("POST", "/workers/worker/functions/demo", strings.NewReader("private payload"))
	r.SetPathValue("name", "demo")
	r.SetPathValue("worker", "worker")
	r.Header.Set("Authorization", "Bearer private token")
	return r
}

func TestAuditCrashRecovery(t *testing.T) {
	const key = "WAS_TEST_CRASH_JOURNAL"
	if path := os.Getenv(key); path != "" {
		j := testJournal(t, path)
		if _, err := j.decide(changeRequest(), auditCaller, "deploy", true); err != nil {
			t.Fatal(err)
		}
		os.Exit(27) // Simulate process loss without running cleanup or recording a result.
	}
	path := auditPath(t)
	child := exec.Command(os.Args[0], "-test.run=^TestAuditCrashRecovery$")
	child.Env = append(os.Environ(), key+"="+path)
	output, err := child.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 27 {
		t.Fatalf("child: %v %s", err, output)
	}
	j := testJournal(t, path)
	var caller, outcome string
	var unfinished bool
	err = j.db.QueryRow("SELECT caller,outcome,finished_ns IS NULL FROM audit_events").Scan(&caller, &outcome, &unfinished)
	if err != nil || caller != auditCaller.String() || outcome != "unknown" || !unfinished {
		t.Fatalf("recovered %q %q %t: %v", caller, outcome, unfinished, err)
	}
	if id, err := j.decide(changeRequest(), auditCaller, "deploy", false); err != nil || id != 2 {
		t.Fatalf("next decision %d: %v", id, err)
	}
}

func TestAuditWriteFailure(t *testing.T) {
	for _, stage := range []string{"decisions", "results"} {
		t.Run(stage, func(t *testing.T) {
			j := testJournal(t, auditPath(t))
			if _, err := j.db.Exec("CREATE TRIGGER stop BEFORE INSERT ON " + stage + " BEGIN SELECT RAISE(ABORT,'write failure'); END"); err != nil {
				t.Fatal(err)
			}
			calls := 0
			backend := transport(func(r *http.Request) (*http.Response, error) {
				calls++
				var state string
				if err := j.db.QueryRow("SELECT outcome FROM audit_events").Scan(&state); err != nil || state != "unknown" {
					t.Fatalf("missing intent before dispatch: %s %v", state, err)
				}
				return &http.Response{StatusCode: 201, Body: io.NopCloser(strings.NewReader("created"))}, nil
			})
			s := scheduler{audit: j, nodes: []*node{{Address: "shm://worker", Capacity: 1}}, client: &http.Client{Transport: backend}}
			w := httptest.NewRecorder()
			s.auditedRequest(w, changeRequest(), auditCaller, "deploy", true)
			if stage == "decisions" {
				if w.Code != 503 || calls != 0 {
					t.Fatalf("status %d calls %d", w.Code, calls)
				}
				return
			}
			if w.Code != 502 || calls != 1 || w.Header().Get("Was-Audit-Id") != "1" || strings.Contains(w.Body.String(), "created") {
				t.Fatalf("status %d calls %d response %s", w.Code, calls, w.Body)
			}
			var state string
			if err := j.db.QueryRow("SELECT outcome FROM audit_events").Scan(&state); err != nil || state != "unknown" {
				t.Fatal(state, err)
			}
		})
	}
}

func TestAuditOutcomes(t *testing.T) {
	j := testJournal(t, auditPath(t))
	for _, tc := range []struct {
		reply proxyReply
		want  string
	}{
		{proxyReply{status: 200}, "applied"},
		{proxyReply{status: 422}, "rejected"},
		{proxyReply{status: 503, rejected: true}, "rejected"},
		{proxyReply{status: 502}, "unknown"},
		{proxyReply{status: 504}, "unknown"},
	} {
		r := changeRequest()
		id, err := j.decide(r, auditCaller, "deploy", true)
		if err != nil {
			t.Fatal(err)
		}
		if err = j.finish(id, deployAction, tc.reply); err != nil {
			t.Fatal(err)
		}
		var outcome string
		if err = j.db.QueryRow("SELECT outcome FROM audit_events WHERE id=? AND finished_ns IS NOT NULL", id).Scan(&outcome); err != nil || outcome != tc.want {
			t.Fatal(outcome, err)
		}
		if err = j.finish(id, deployAction, tc.reply); err == nil {
			t.Fatal("overwrote completed event")
		}
	}
}

func TestAuditPrivatePath(t *testing.T) {
	path := auditPath(t)
	if err := os.Chmod(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"relative.db", path} {
		if j, err := openJournal(name, auditProxy); err == nil {
			j.db.Close()
			t.Fatal("accepted", name)
		}
	}
}

func TestSensitiveReadAudit(t *testing.T) {
	path := auditPath(t)
	j := testJournal(t, path)
	calls := 0
	backend := transport(func(r *http.Request) (*http.Response, error) {
		calls++
		var pending int
		if err := j.db.QueryRow("SELECT count(*) FROM audit_reads WHERE outcome='unknown' AND finished_ns IS NULL").Scan(&pending); err != nil || pending != 1 {
			t.Fatalf("read without durable decision: %d %v", pending, err)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("private payload"))}, nil
	})
	s := scheduler{audit: j, nodes: []*node{{Address: "shm://worker", Capacity: 1}}, client: &http.Client{Transport: backend}}
	read := func(allowed bool) *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", "/workers/worker/traces/demo", nil)
		r.SetPathValue("name", "demo")
		r.SetPathValue("worker", "worker")
		w := httptest.NewRecorder()
		s.auditedRequest(w, r, auditCaller, tracesAction, allowed)
		return w
	}
	if w := read(false); w.Code != 403 || calls != 0 || w.Header().Get("Was-Audit-Id") != "read-1" {
		t.Fatal(w, calls)
	}
	if w := read(true); w.Code != 200 || calls != 1 || w.Body.String() != "private payload" {
		t.Fatal(w, calls)
	}
	if err := j.finish(2, tracesAction, proxyReply{status: 404}); err == nil {
		t.Fatal("overwrote completed read")
	}
	if _, err := j.db.Exec("CREATE TRIGGER stop_read BEFORE UPDATE ON audit_reads BEGIN SELECT RAISE(ABORT,'write failure'); END"); err != nil {
		t.Fatal(err)
	}
	if w := read(true); w.Code != 502 || calls != 2 || strings.Contains(w.Body.String(), "private payload") {
		t.Fatal(w, calls)
	}
	if _, err := j.db.Exec("CREATE TRIGGER stop_decision BEFORE INSERT ON audit_reads BEGIN SELECT RAISE(ABORT,'write failure'); END"); err != nil {
		t.Fatal(err)
	}
	if w := read(true); w.Code != 503 || calls != 2 {
		t.Fatal(w, calls)
	}
	if err := j.db.Close(); err != nil {
		t.Fatal(err)
	}
	j = testJournal(t, path)
	var outcomes string
	if err := j.db.QueryRow("SELECT group_concat(outcome) FROM (SELECT outcome FROM audit_reads ORDER BY id)").Scan(&outcomes); err != nil || outcomes != "denied,read,unknown" {
		t.Fatal(err, outcomes)
	}
}

func TestAuditIdentifiersSurviveRetention(t *testing.T) {
	path := auditPath(t)
	j := testJournal(t, path)
	if _, err := j.decide(changeRequest(), auditCaller, jobsAction, false); err != nil {
		t.Fatal(err)
	}
	// Reproduce a journal from before change IDs were protected from reuse.
	if _, err := j.db.Exec(`
DROP VIEW audit_events;
DROP TABLE results;
DROP TABLE decisions;
CREATE TABLE decisions (id INTEGER PRIMARY KEY, started_ns INTEGER NOT NULL,
 proxy TEXT NOT NULL, caller TEXT NOT NULL, action TEXT NOT NULL,
 worker TEXT, function TEXT, allowed INTEGER NOT NULL) STRICT;
CREATE TABLE results (id INTEGER PRIMARY KEY REFERENCES decisions(id),
 finished_ns INTEGER NOT NULL, status INTEGER NOT NULL, outcome TEXT NOT NULL) STRICT;
CREATE VIEW audit_events AS SELECT id FROM decisions;
INSERT INTO decisions VALUES(73,1,'proxy','caller','deploy','worker','demo',1);
INSERT INTO results VALUES(73,2,201,'applied');
INSERT INTO decisions VALUES(81,2,'proxy','caller','delete','worker','demo',1);
INSERT INTO results VALUES(81,2,200,'invalid');`); err != nil {
		t.Fatal(err)
	}
	if err := j.db.Close(); err != nil {
		t.Fatal(err)
	}
	// A constraint violation during the second copy must roll back both
	// table renames and preserve the original journal for repair.
	if bad, err := openJournal(path, auditProxy); err == nil {
		bad.db.Close()
		t.Fatal("upgraded an inconsistent journal")
	}
	db, err := journalDB(path, journalPrune)
	if err != nil {
		t.Fatal(err)
	}
	var old bool
	if err := db.QueryRow(legacyChanges).Scan(&old); err != nil || !old {
		t.Fatalf("migration failed to roll back: %v %v", old, err)
	}
	if _, err := db.Exec("DELETE FROM results WHERE id=81"); err != nil {
		t.Fatal(err)
	}
	db.Close()
	j = testJournal(t, path)
	var state string
	if err := j.db.QueryRow("SELECT outcome FROM audit_events WHERE id=73").Scan(&state); err != nil || state != "applied" {
		t.Fatal(state, err)
	}
	if err := j.db.QueryRow("SELECT outcome FROM audit_reads WHERE id=1").Scan(&state); err != nil || state != "denied" {
		t.Fatal(state, err)
	}
	if err := j.finish(81, deleteAction, proxyReply{status: 200}); err != nil {
		t.Fatal(err)
	}
	if _, err := j.db.Exec("DELETE FROM results; DELETE FROM decisions"); err != nil {
		t.Fatal(err)
	}
	if id, err := j.decide(changeRequest(), auditCaller, deployAction, false); err != nil || id != 82 {
		t.Fatalf("expected 82 after emptying upgraded journal, got %d: %v", id, err)
	}
}
