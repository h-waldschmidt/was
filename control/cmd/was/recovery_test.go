package main

import (
	"testing"
	"time"

	"was/control/internal/local"
)

func TestRecoveryUsesScheduledBoundaryAndCompletionOrder(t *testing.T) {
	const n = 600
	p := loadPhases(n, 1000, 2000)
	if p[1].offset != 600*time.Millisecond || p[2].offset != 900*time.Millisecond {
		t.Fatal("phase clocks drifted")
	}
	for _, stage := range p {
		for i := range stage.results {
			stage.results[i] = loadSample{status: "ok", elapsed: 50_000}
		}
	}
	// The last two burst calls are due 1 ms and 500 us before recovery.
	p[1].results[n-2].elapsed = 3_000_000
	p[1].results[n-1] = loadSample{status: "rejected", startDelay: 600_000, elapsed: 800_000}
	recovery := p[2].results
	recovery[0].elapsed = 4_000_000
	// A skip and a refusal reset the streak even with 100% of returned
	// successes on time. One late success in the next window is allowed.
	recovery[100] = loadSample{status: "skipped"}
	recovery[150] = loadSample{status: "rejected", elapsed: 100}
	recovery[200].startDelay = 100_000
	recovery[200].elapsed = 120_000
	r := recoveryReport(p, p[0].summary(), 0)
	for key, want := range map[string]any{
		"in_flight_at_boundary": 1, "prior_starts_after_boundary": 1,
		"prior_drained_ns": int64(2_000_000), "first_success_index": 1, "first_success_ns": int64(1_050_000),
		"reference_ns": int64(50_000), "stable_from_index": 200, "stable_ns": int64(499_050_000),
	} {
		if r[key] != want {
			t.Errorf("%s = %v want %v", key, r[key], want)
		}
	}
}

func TestRecoveryCannotClaimStabilityWithoutEvidence(t *testing.T) {
	phases := loadPhases(299, 1000, 30000)
	for i := range phases[2].results {
		phases[2].results[i] = loadSample{status: "skipped"}
	}
	empty := recoveryReport(phases, map[string]any{}, 0)
	if empty["stable_ns"] != nil || empty["first_success_ns"] != nil || empty["reference_ns"] != nil {
		t.Fatal(empty)
	}
	for i := range phases[2].results {
		phases[2].results[i] = loadSample{status: "ok", elapsed: 3}
	}
	short := recoveryReport(phases, map[string]any{"scheduled_to_reply_ns": map[string]int64{"p99": 5}}, 0)
	if short["first_success_ns"] != int64(3) || short["stable_ns"] != nil {
		t.Fatal(short)
	}
}

func TestContinuousCountsAndRawIPCTiming(t *testing.T) {
	report := fixedRate(loadConfig{samples: 2, rate: 1000, limit: 6, burstRate: 30000}, func(timing *invocationResult) error {
		timing.ipc = &local.ExchangeTiming{SendNS: 12, WaitNS: 99, ParkedNS: 80, Parks: 1}
		return nil
	})
	phases := report["phases"].([]map[string]any)
	if len(phases) != 3 || report["outcomes"].(map[string]int)["ok"] != 6 {
		t.Fatal(report)
	}
	for _, phase := range phases {
		ipc := phase["ipc"].(map[string]any)
		if ipc["parked_calls"] != 2 || ipc["empty_wake_calls"] != 0 || phase["execution_ns"] != nil {
			t.Fatal(phase)
		}
		for _, call := range phase["slowest_calls"].([]map[string]int64) {
			_, wait := call["worker_wait_ns"]
			_, execution := call["execution_ns"]
			if wait || execution || call["ipc_parked_ns"] != 80 {
				t.Fatal(call)
			}
		}
	}
}

func TestIPCTimingPairsResiduals(t *testing.T) {
	samples := loadResults{
		{status: "ok", elapsed: 100, startDelay: 10, ipc: &local.ExchangeTiming{SendNS: 10, WaitNS: 30, ParkedNS: 15, Parks: 2, EmptyWakes: 1}},
		{status: "ok", elapsed: 200, startDelay: 50, ipc: &local.ExchangeTiming{SendNS: 20, WaitNS: 120}},
		{status: "rejected", elapsed: 300},
	}
	report := samples.ipcReport()
	residual := report["client_ns"].(map[string]int64)
	if report["calls"] != 2 || report["empty_wake_calls"] != 1 || residual["max"] != 50 || residual["p50"] != 10 {
		t.Fatal(report)
	}
	if samples.slowest(false)[1]["ipc_parked_ns"] != 15 {
		t.Fatal("timings paired with wrong arrival")
	}
}

func TestBudgetIncludesEveryArrivalAndCountsMissesOnce(t *testing.T) {
	p := loadPhase{rate: 1000, results: loadResults{
		{status: "ok", elapsed: 2_000_000, startDelay: 1_000_000},
		{status: "ok", elapsed: 2_000_001, startDelay: 1_500_000, missed: true},
		{status: "ok", elapsed: 1_900_000, missed: true},
		{status: "skipped"},
		{status: "timeout"},
		{status: "failed"},
		{status: "rejected", startDelay: 1_000_001, elapsed: 1_100_000},
	}}
	report := p.invocations(loadConfig{workerTimings: true, budgetNS: 2_000_000})
	b := report["budget"].(map[string]int64)
	if b["on_time"] != 1 || b["missed"] != 6 || b["late_replies"] != 1 || b["worker_only_misses"] != 1 {
		t.Fatal(b)
	}
	late := report["late_start_outcomes"].(map[string]int)
	if report["late_starts"] != 2 || late["ok"] != 1 || late["rejected"] != 1 || report["late_start_deadline_misses"] != 1 {
		t.Fatal(report)
	}
}

func TestAbsoluteBudgetIsIndependentOfSteadyLatency(t *testing.T) {
	p := loadPhases(400, 1000, 30000)
	for i := range p[2].results {
		p[2].results[i] = loadSample{status: "ok", elapsed: 1_000_000}
	}
	steady := map[string]any{"scheduled_to_reply_ns": map[string]int64{"p99": 2_000_000}}
	// A poor steady p99 hides late replies. The absolute budget still fails.
	r := recoveryReport(p, steady, 999_999)
	if r["stable_ns"] == nil || r["budget_stable_ns"] != nil {
		t.Fatal(r)
	}
	// Worker misses also count, including when the client meets its budget.
	p[2].results[0].missed, p[2].results[1].missed = true, true
	r = recoveryReport(p, steady, 1_000_000)
	if r["stable_from_index"] != 0 || r["budget_stable_from_index"] != 100 || r["budget_stable_ns"] != int64(400_000_000) {
		t.Fatal(r)
	}
	// A fully refused steady phase supplies no relative reference.
	r = recoveryReport(p, map[string]any{}, 1_000_000)
	if r["stable_ns"] != nil || r["budget_stable_ns"] == nil {
		t.Fatal(r)
	}
}
