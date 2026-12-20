package main

const (
	window      = 100
	consecutive = 3
	required    = 99
)

// A late success is counted only once, even when the worker also missed
// its own deadline. A skipped arrival consumes exactly the same budget.
func (results loadResults) budget(limit int64) map[string]int64 {
	var onTime, late, workerOnly int64
	for i := range results {
		r := &results[i]
		switch {
		case r.status != "ok":
			continue
		case r.elapsed > limit:
			late++
		case r.missed:
			workerOnly++
		default:
			onTime++
		}
	}
	return map[string]int64{"limit_ns": limit, "on_time": onTime, "missed": int64(len(results)) - onTime, "late_replies": late, "worker_only_misses": workerOnly}
}

// Recovery times are relative to the scheduled end of the burst. A call
// belongs to its scheduled phase, regardless of when it starts or finishes.
func recoveryReport(phases []loadPhase, steady map[string]any, budgetNS int64) map[string]any {
	recovery := phases[2]
	var inFlight, delayed int
	var drained int64
	for _, phase := range phases[:2] {
		for i := range phase.results {
			r := &phase.results[i]
			due := (phase.offset + phase.arrival(i) - recovery.offset).Nanoseconds()
			if r.status == "skipped" || due+r.elapsed <= 0 {
				continue
			}
			drained = max(drained, due+r.elapsed)
			if due+r.startDelay < 0 {
				inFlight++
			} else {
				delayed++
			}
		}
	}

	report := map[string]any{
		"in_flight_at_boundary": inFlight, "prior_starts_after_boundary": delayed, "prior_drained_ns": drained,
		"first_success_ns": nil, "stable_ns": nil, "reference_ns": nil,
		"window_arrivals": window, "required_on_time": required, "required_windows": consecutive,
	}
	// The relative comparison is preserved even if an absolute budget
	// was supplied. Compute neither threshold from recovery itself.
	if latency, ok := steady["scheduled_to_reply_ns"].(map[string]int64); ok {
		reference := latency["p99"]
		report["reference_ns"] = reference
		if at, from, ok := recovery.stable(drained, reference, false); ok {
			report["stable_ns"], report["stable_from_index"] = at, from
		}
	}
	if budgetNS > 0 {
		report["budget_ns"], report["budget_stable_ns"] = budgetNS, nil
		if at, from, ok := recovery.stable(drained, budgetNS, true); ok {
			report["budget_stable_ns"], report["budget_stable_from_index"] = at, from
		}
	}
	// Find the earliest verified reply, including out-of-order completions.
	var first int64
	for i := range recovery.results {
		r := &recovery.results[i]
		if r.status != "ok" {
			continue
		}
		at := recovery.arrival(i).Nanoseconds() + r.elapsed
		if report["first_success_ns"] == nil || at < first {
			first = at
			report["first_success_ns"], report["first_success_index"] = first, i
		}
	}
	return report
}

// Use disjoint windows and count every scheduled arrival. Refusals,
// skips and late completions all consume the same allowance.
func (p loadPhase) stable(drained, limit int64, requireWorkerDeadline bool) (int64, int, bool) {
	var observed int64
	onTime, streak := 0, 0
	for i := range p.results {
		r := &p.results[i]
		due := p.arrival(i).Nanoseconds()
		observed = max(observed, due+max(r.lag, r.elapsed))
		if r.status == "ok" && limit > 0 && r.elapsed <= limit && (!requireWorkerDeadline || !r.missed) {
			onTime++
		}
		if (i+1)%window != 0 {
			continue
		}
		begin := p.arrival(i + 1 - window).Nanoseconds()
		if begin >= drained && onTime >= required {
			streak++
		} else {
			streak = 0
		}
		if streak == consecutive {
			return observed, i + 1 - window*consecutive, true
		}
		onTime = 0
	}
	return 0, 0, false
}
