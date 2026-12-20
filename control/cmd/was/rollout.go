package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/urfave/cli/v2"

	"was/control/internal/artifact"
	"was/control/internal/local"
)

type rolloutReport struct {
	PlanID     string          `json:"plan_id"`
	Status     string          `json:"status"`
	Name       string          `json:"name"`
	ABI        string          `json:"abi"`
	SHA256     string          `json:"sha256"`
	Contract   string          `json:"contract_sha256"`
	Slots      int             `json:"total_slots"`
	Reconciled bool            `json:"reconciled,omitempty"`
	Workers    []rolloutWorker `json:"workers"`
}

type rolloutWorker struct {
	Address  string `json:"address"`
	Previous string `json:"previous_revision"`
	OldSHA   string `json:"previous_sha256"`
	Slots    int    `json:"slots"`
	Action   string `json:"action"`
	Status   string `json:"status"`
	Revision string `json:"revision,omitempty"`
}

type activeRevision struct {
	Revision string
	SHA256   string
	Active   bool
}

func readActive(client *http.Client, host, name string) (activeRevision, error) {
	data, err := request(client, host, "functions/"+name+"/revisions", "", 0, nil, nil)
	if err != nil {
		return activeRevision{}, err
	}
	var history []activeRevision
	if err := json.Unmarshal(data, &history); err != nil {
		return activeRevision{}, err
	}
	var active activeRevision
	for _, r := range history {
		if !r.Active {
			continue
		}
		if active.Active || !uuidPattern.MatchString(r.Revision) || !artifact.ValidDigest(r.SHA256) {
			return activeRevision{}, errors.New("inconsistent revision history")
		}
		active = r
	}
	if !active.Active {
		return active, errors.New("missing active revision")
	}
	return active, nil
}

type rolloutFunction struct {
	artifact.Build
	Concurrency         int
	Name, ABI, Revision string
	Stateful, Periodic  *bool
	Schema              json.RawMessage
}

// Require the live registry and durable history to agree. Each read is a
// snapshot. The final compare-and-replace runs under the worker's own lock.
func inspectWorker(client *http.Client, host, name string) (rolloutFunction, activeRevision, error) {
	var current rolloutFunction
	var active activeRevision
	data, err := request(client, host, "functions", "", 0, nil, nil)
	if err != nil {
		return current, active, err
	}
	var list []rolloutFunction
	if err := json.Unmarshal(data, &list); err != nil {
		return current, active, err
	}
	for _, f := range list {
		if f.Name == name {
			if current.Name != "" {
				return current, active, errors.New("duplicate function in registry")
			}
			current = f
		}
	}
	if !uuidPattern.MatchString(current.Revision) || current.Stateful == nil || *current.Stateful || current.Periodic == nil || *current.Periodic {
		return current, active, errors.New("rollout requires an active, durable, stateless on-demand function")
	}
	if !artifact.ValidDigest(current.Contract) || !artifact.ValidDigest(current.SHA256) ||
		current.Concurrency < 1 || current.Concurrency > 16 {
		return current, active, errors.New("missing or invalid worker build metadata, upgrade the worker before rollout")
	}
	if current.ABI != "i32" && ((current.ABI != "bytes" && current.ABI != "wit") ||
		len(current.Schema) == 0 || bytes.Equal(current.Schema, []byte("null"))) {
		return current, active, errors.New("unsupported or undeclared function interface")
	}
	active, err = readActive(client, host, name)
	if err == nil && (active.Revision != current.Revision || active.SHA256 != current.SHA256) {
		err = errors.New("active revision changed during inspection")
	}
	return current, active, err
}

func planRollout(client *http.Client, nodes, name string, module []byte, input, want string) (rolloutReport, error) {
	report := rolloutReport{Name: name, SHA256: fmt.Sprintf("%x", sha256.Sum256(module)), Status: "preview"}
	hosts := strings.Split(nodes, ",")
	if len(hosts) > 32 {
		return report, errors.New("rollout supports up to 32 direct workers")
	}
	var schema json.RawMessage
	seen := map[string]bool{}
	for _, host := range hosts {
		if !local.Valid(host) && !(strings.HasPrefix(host, "https://") && local.Remote(host)) {
			return report, fmt.Errorf("expected a direct shm://NAME or https://IP:port, got %q", host)
		}
		f, active, err := inspectWorker(client, host, name)
		if err != nil {
			return report, fmt.Errorf("inspect %s: %w", host, err)
		}
		if seen[host] || seen[active.Revision] {
			return report, fmt.Errorf("duplicate worker or active revision at %s", host)
		}
		seen[host], seen[active.Revision] = true, true
		if report.ABI == "" {
			report.ABI, report.Contract, schema = f.ABI, f.Contract, f.Schema
		} else if f.ABI != report.ABI || f.Contract != report.Contract || !bytes.Equal(schema, f.Schema) {
			return report, fmt.Errorf("different active interfaces at %s and %s", hosts[0], host)
		}
		action := "replace"
		if active.SHA256 == report.SHA256 {
			action = "keep"
		}
		report.Slots += f.Concurrency
		report.Workers = append(report.Workers, rolloutWorker{
			Address: host, Previous: active.Revision, OldSHA: active.SHA256,
			Slots: f.Concurrency, Action: action, Status: "pending",
		})
	}
	header := coreModuleV1Header
	if report.ABI == "wit" {
		header = componentHeader
		if !json.Valid([]byte(input)) {
			return report, errors.New("invalid WIT probe input")
		}
	}
	if !bytes.HasPrefix(module, header) {
		return report, errors.New("module header does not match the active ABI")
	}
	id, err := report.id(input, want)
	report.PlanID = id
	return report, err
}

func (w *rolloutWorker) apply(client *http.Client, report *rolloutReport, body []byte, probe checkedCall) error {
	if w.Action == "replace" {
		// Once the request leaves, only a valid receipt confirms the new ID.
		// Never guess or try an automatic rollback after losing a response.
		w.Status = "unknown"
		reply, err := postDeployment(client, local.Base(w.Address)+"/functions/"+report.Name+"/replace/"+w.Previous, body)
		if err != nil {
			var rejection *deploymentError
			if errors.As(err, &rejection) && rejection.code >= 400 && rejection.code < 500 && rejection.code != http.StatusRequestTimeout {
				w.Status = "rejected"
			}
			return err
		}
		var installed struct{ Name, Revision, Status, ABI string }
		if json.Unmarshal(reply, &installed) != nil || installed.Status != "updated" || installed.Name != report.Name ||
			installed.ABI != report.ABI || !uuidPattern.MatchString(installed.Revision) || installed.Revision == w.Previous {
			return errors.New("invalid replacement receipt")
		}
		w.Revision, w.Status = installed.Revision, "installed"
	} else {
		w.Revision = w.Previous
	}
	verify := func() error {
		active, err := readActive(client, w.Address, report.Name)
		if err != nil {
			return err
		}
		if active.Revision != w.Revision || active.SHA256 != report.SHA256 {
			return errors.New("active revision or module digest changed")
		}
		return nil
	}
	if err := verify(); err != nil {
		return err
	}
	w.Status = "unverified"
	var result invocationResult
	if err := probe(w.Address, &result); err != nil {
		return fmt.Errorf("probe: %w", err)
	}
	if result.DeadlineMissed {
		return errors.New("probe missed the worker deadline")
	}
	if err := verify(); err != nil {
		return err
	}
	w.Status = "verified"
	return nil
}

func rollout(c *cli.Context, client *http.Client) error {
	name, input, want := c.Args().First(), c.Args().Get(2), c.String("expect")
	if !utf8.ValidString(input) || !utf8.ValidString(want) || len(input) > 64<<10 || len(want) > 64<<10 {
		return errors.New("rollout requires UTF-8 input and expected output up to 64 KiB each")
	}
	module, err := readModule(c.Args().Get(1))
	if err != nil {
		return err
	}
	report, err := planRollout(client, c.String("nodes"), name, module, input, want)
	if err != nil {
		return err
	}
	if limit := c.Int("max-slots"); limit > 0 && report.Slots > limit {
		return fmt.Errorf("rollout requires %d active slots, limit is %d", report.Slots, limit)
	}
	if c.IsSet("reconcile") {
		if err := report.reconcile(c.String("reconcile"), input, want); err != nil {
			return err
		}
	}
	pin := artifact.Pin{SHA256: report.SHA256, Contract: report.Contract}
	probe, err := prepareCall(client, name+pin.Suffix(), report.ABI, input, want, true)
	if err != nil {
		return fmt.Errorf("invalid rollout probe: %w", err)
	}
	out := json.NewEncoder(c.App.Writer)
	if !c.IsSet("apply-plan") {
		return out.Encode(report)
	}
	if c.String("apply-plan") != report.PlanID {
		return errors.New("rollout plan changed, preview again before applying")
	}
	body, err := json.Marshal(map[string][]byte{"wasm_b64": module})
	if err != nil {
		return err
	}
	changed := 0
	for i := range report.Workers {
		w := &report.Workers[i]
		if w.Action == "replace" {
			if limit := c.Int("batch-size"); limit != 0 && changed >= limit {
				report.Status = "partial"
				return out.Encode(report)
			}
			changed++
		}
		if err := w.apply(client, &report, body, probe); err != nil {
			report.Status = "halted"
			return errors.Join(fmt.Errorf("rollout stopped at %s: %w", w.Address, err), out.Encode(report))
		}
	}
	report.Status = "complete"
	return out.Encode(report)
}
