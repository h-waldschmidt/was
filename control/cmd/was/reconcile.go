package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
)

// Bind the worker order, preconditions, active slot budget, artifact, public
// contract and probe. The report never needs to contain the probe values.
func (r rolloutReport) id(input, want string) (string, error) {
	r.PlanID = ""
	hash := sha256.New()
	if err := json.NewEncoder(hash).Encode([]any{"was-rollout-v2", r, input, want}); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

// The file is evidence of a reviewed plan, never a source of addresses or
// deployment instructions. Use only independently inspected live targets.
func (r *rolloutReport) reconcile(file, input, want string) error {
	f, err := os.Open(file)
	if err != nil {
		return err
	}
	defer f.Close()
	const limit = 64 << 10
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return err
	}
	var saved rolloutReport
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if len(data) > limit || decoder.Decode(&saved) != nil || decoder.Decode(new(any)) != io.EOF ||
		saved.Status != "preview" || saved.Reconciled {
		return errors.New("expected an original rollout preview up to 64 KiB")
	}
	id, err := saved.id(input, want)
	if err != nil {
		return err
	}
	if saved.PlanID != id || saved.Name != r.Name || saved.SHA256 != r.SHA256 ||
		saved.ABI != r.ABI || saved.Contract != r.Contract || saved.Slots != r.Slots ||
		len(saved.Workers) != len(r.Workers) {
		return errors.New("saved plan, probe, module, contract or capacity changed")
	}
	for i, current := range r.Workers {
		old := saved.Workers[i]
		if old.Address != current.Address || old.Slots != current.Slots || old.Status != "pending" || old.Revision != "" {
			return fmt.Errorf("target order or capacity changed at %s", current.Address)
		}
		// Accept progress only toward the reviewed artifact. Never overwrite a
		// new UUID just because its bytes happen to match an older baseline.
		if current.Previous == old.Previous && current.OldSHA == old.OldSHA && current.Action == old.Action {
			continue
		}
		if old.Action == "replace" && current.Action == "keep" && current.Previous != old.Previous {
			continue
		}
		return fmt.Errorf("unreviewed revision on %s, preview again", current.Address)
	}
	r.PlanID = saved.PlanID
	r.Reconciled = true
	return nil
}
