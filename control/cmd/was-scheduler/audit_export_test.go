package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func loadExport(t *testing.T, path string) []auditEvent {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil || st.Mode().Perm() != 0600 {
		t.Fatal(st, err)
	}
	data, err := os.ReadFile(path)
	if err != nil || strings.Contains(string(data), "private") {
		t.Fatal("failed to read sanitized archive", err)
	}
	var records []auditEvent
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var e auditEvent
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			t.Fatal(err)
		}
		records = append(records, e)
	}
	return records
}

func TestAuditExportAndIndependentRetention(t *testing.T) {
	path := auditPath(t)
	j := testJournal(t, path)
	for _, op := range []action{jobsAction, deployAction} {
		for i := 1; i <= 3; i++ {
			id, err := j.decide(changeRequest(), auditCaller, op, i != 2)
			if err != nil || id != int64(i) {
				t.Fatal(id, err)
			}
			if i == 1 {
				if err := j.finish(id, op, proxyReply{status: 200}); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	// The third record has no result. Export it for inspection but never
	// discard it on the basis of its start time.
	if _, err := j.db.Exec(`
UPDATE decisions SET started_ns=1;
UPDATE results SET finished_ns=2;
UPDATE audit_reads SET started_ns=1,finished_ns=CASE WHEN finished_ns IS NOT NULL THEN 2 END;`); err != nil {
		t.Fatal(err)
	}
	before := time.Unix(0, 3).UTC().Format(time.RFC3339Nano)
	for _, stream := range []string{"reads", "changes"} {
		prefix, op, want := "read-", jobsAction, "read"
		if stream == "changes" {
			prefix, op, want = "", deployAction, "applied"
		}
		o := exportOptions{stream: stream, limit: 10}
		out := path + "." + stream
		report, err := o.export(t.Context(), path, out)
		if err != nil || report.Exported != 3 || report.Pruned != 0 || report.HasMore {
			t.Fatal(report, err)
		}
		all := loadExport(t, out)
		if len(all) != 3 || all[0].Reference != prefix+"1" || all[0].Outcome != want || all[0].Finished == nil ||
			all[1].Outcome != "denied" || all[2].Outcome != "unknown" || all[2].Finished != nil || all[2].Status != nil ||
			all[0].Caller != auditCaller.String() || all[0].Proxy != auditProxy.String() || *all[0].Function != "demo" {
			t.Fatal(all)
		}
		o.before, o.prune, o.limit = before, true, 1
		for i := int64(1); i <= 3; i++ {
			output := out + "." + all[i-1].Reference
			page, err := o.export(t.Context(), path, output)
			if err != nil || page.Scanned != 1 || page.NextAfterID != i || page.HasMore != (i < 3) {
				t.Fatal(page, err)
			}
			if i < 3 {
				if page.Pruned != 1 || page.Exported != 1 || loadExport(t, output)[0].Reference != all[i-1].Reference {
					t.Fatal(page)
				}
			} else if _, err := os.Stat(output); !os.IsNotExist(err) || page.Pruned != 0 || page.Exported != 0 {
				t.Fatal(page, err)
			}
			o.after = page.NextAfterID
		}
		if err := j.finish(3, op, proxyReply{status: 502}); err != nil {
			t.Fatal(err)
		}
		o.after = 0
		// The result arrived later than the cutoff. Once it ages out, a
		// finalized unknown can be archived without being mistaken for success.
		if page, err := o.export(t.Context(), path, out+".early"); err != nil || page.Pruned != 0 || page.Scanned != 1 {
			t.Fatal(page, err)
		}
		o.before = time.Now().UTC().Format(time.RFC3339Nano)
		if page, err := o.export(t.Context(), path, out+".late"); err != nil || page.Pruned != 1 || loadExport(t, out+".late")[0].Outcome != "unknown" {
			t.Fatal(page, err)
		}
		if id, err := j.decide(changeRequest(), auditCaller, op, false); err != nil || id != 4 {
			t.Fatal(id, err)
		}
	}
}

func TestAuditExportNeverPrunesOnFailure(t *testing.T) {
	path := auditPath(t)
	j := testJournal(t, path)
	id, err := j.decide(changeRequest(), auditCaller, deployAction, true)
	if err != nil {
		t.Fatal(err)
	}
	if err = j.finish(id, deployAction, proxyReply{status: 201}); err != nil {
		t.Fatal(err)
	}
	o := exportOptions{stream: "changes", before: time.Now().UTC().Format(time.RFC3339Nano), prune: true, limit: 5}
	out := path + ".existing"
	if err := os.WriteFile(out, []byte("existing"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{out, path + "-wal", filepath.Join(path+".absent", "archive"), "relative"} {
		if _, err = o.export(t.Context(), path, name); err == nil {
			t.Fatalf("accepted %q", name)
		}
	}
	if data, err := os.ReadFile(out); err != nil || string(data) != "existing" {
		t.Fatal(err, string(data))
	}
	if _, err = j.db.Exec(`CREATE TRIGGER stop_delete BEFORE DELETE ON decisions BEGIN SELECT RAISE(ABORT,'write failure'); END`); err != nil {
		t.Fatal(err)
	}
	out = path + ".published"
	if _, err = o.export(t.Context(), path, out); err == nil || !strings.Contains(err.Error(), "archive published") {
		t.Fatal(err)
	}
	if e := loadExport(t, out)[0]; e.Outcome != "applied" || e.Reference != "1" {
		t.Fatal(e)
	}
	var state string
	if err := j.db.QueryRow("SELECT outcome FROM audit_events WHERE id=1").Scan(&state); err != nil || state != "applied" {
		t.Fatal(state, err)
	}
}

func TestAuditExportRechecksRowsBeforePruning(t *testing.T) {
	path := auditPath(t)
	j := testJournal(t, path)
	for range 2 {
		if _, err := j.decide(changeRequest(), auditCaller, tracesAction, false); err != nil {
			t.Fatal(err)
		}
	}
	o := exportOptions{stream: "reads"}
	page, err := o.read(t.Context(), j.db, "ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := j.db.Exec("UPDATE audit_reads SET worker='changed' WHERE id=2"); err != nil {
		t.Fatal(err)
	}
	if err := o.remove(t.Context(), j.db, page); err == nil {
		t.Fatal("pruned changed data")
	}
	if all, err := o.read(t.Context(), j.db, "ORDER BY id"); err != nil || len(all) != 2 {
		t.Fatal(all, err)
	}
}

func TestAuditExportRequiresExplicitRetention(t *testing.T) {
	path := auditPath(t)
	testJournal(t, path)
	for _, o := range []exportOptions{
		{stream: "changes", limit: 1, prune: true},
		{stream: "reads", limit: 1, before: "not a timestamp"},
		{stream: "reads", limit: 1, before: "2999-01-01T00:00:00Z", prune: true},
		{stream: "anything", limit: 1},
		{stream: "changes", limit: maxAuditPage + 1},
		{stream: "reads", limit: 1, after: -1},
	} {
		if _, err := o.export(t.Context(), path, path+".bad"); err == nil {
			t.Fatal(o)
		}
	}
	o := exportOptions{stream: "reads", limit: 5}
	if _, err := o.export(t.Context(), path+".absent", path+".new"); err == nil {
		t.Fatal("opened absent journal")
	}
	if _, err := os.Stat(path + ".absent"); !os.IsNotExist(err) {
		t.Fatal(err)
	}
}

func TestAuditExportReadsCommittedPageDuringWrite(t *testing.T) {
	path := auditPath(t)
	j := testJournal(t, path)
	if _, err := j.decide(changeRequest(), auditCaller, jobsAction, false); err != nil {
		t.Fatal(err)
	}
	tx, err := j.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec("UPDATE audit_reads SET worker='uncommitted'"); err != nil {
		t.Fatal(err)
	}
	o := exportOptions{stream: "reads", limit: maxAuditPage}
	out := path + "-snapshot.jsonl"
	if _, err = o.export(t.Context(), path, out); err != nil {
		t.Fatal(err)
	}
	events := loadExport(t, out)
	if len(events) != 1 || events[0].Worker == nil || *events[0].Worker != "worker" {
		t.Fatal(events)
	}
}
