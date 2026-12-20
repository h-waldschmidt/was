package main

import (
	"errors"
	"net"
	"sync"
	"time"

	"was/control/internal/local"
)

type loadSample struct {
	lag, startDelay, elapsed     int64
	worker, execution, admission int64
	polls                        int
	status                       string
	missed                       bool
	ipc                          *local.ExchangeTiming
}

func (r *loadSample) roundTrip() int64 { return r.elapsed - r.startDelay }

type loadConfig struct {
	samples, rate, limit, burstRate int
	start                           time.Time
	workerTimings                   bool
	budgetNS                        int64
}

func fixedRate(cfg loadConfig, call func(*invocationResult) error) map[string]any {
	phases := loadPhases(cfg.samples, cfg.rate, cfg.burstRate)
	runSchedule(phases, cfg.limit, cfg.start, func(r *loadSample) error {
		var timing invocationResult
		if err := call(&timing); err != nil {
			return err
		}
		if cfg.workerTimings && (timing.Execution < 0 || timing.Elapsed < timing.Execution) {
			return errors.New("inconsistent worker timings")
		}
		r.worker, r.execution, r.missed, r.ipc = timing.Elapsed, timing.Execution, timing.DeadlineMissed, timing.ipc
		return nil
	})
	if len(phases) == 1 {
		return phases[0].invocations(cfg)
	}
	reports := make([]map[string]any, len(phases))
	counts := make(map[string]int)
	for i, stage := range phases {
		reports[i] = stage.invocations(cfg)
		for status, n := range reports[i]["outcomes"].(map[string]int) {
			counts[status] += n
		}
	}
	return map[string]any{
		"phases": reports, "outcomes": counts, "scheduled": len(phases) * cfg.samples,
		"recovery": recoveryReport(phases, reports[0], cfg.budgetNS),
	}
}

func (phase loadPhase) invocations(cfg loadConfig) map[string]any {
	report, results := phase.summary(), phase.results
	if cfg.budgetNS > 0 {
		report["budget"] = results.budget(cfg.budgetNS)
	}
	if ipc := results.ipcReport(); ipc != nil {
		report["ipc"] = ipc
	}
	if report["round_trip_ns"] != nil && (cfg.workerTimings || report["ipc"] != nil) {
		report["slowest_calls"] = results.slowest(cfg.workerTimings)
	}
	if !cfg.workerTimings {
		return report
	}
	missed, lateMissed := 0, 0
	period := phase.arrival(1).Nanoseconds()
	for i := range results {
		if results[i].missed {
			missed++
			if results[i].startDelay > period {
				lateMissed++
			}
		}
	}
	report["deadline_misses"] = missed
	report["late_start_deadline_misses"] = lateMissed
	if report["round_trip_ns"] != nil {
		scratch := make([]int64, 0, len(results))
		report["worker_elapsed_ns"] = results.distribution(scratch, func(r *loadSample) int64 { return r.worker })
		report["worker_wait_ns"] = results.distribution(scratch, func(r *loadSample) int64 { return r.worker - r.execution })
		report["execution_ns"] = results.distribution(scratch, func(r *loadSample) int64 { return r.execution })
		// Subtract paired samples, never independent percentiles. This residual
		// includes client work, transport, routing and handler scheduling.
		report["outside_worker_ns"] = results.distribution(scratch, func(r *loadSample) int64 { return max(0, r.roundTrip()-r.worker) })
	}
	return report
}

type loadResults []loadSample

func (results loadResults) ipcReport() map[string]any {
	var calls, parked, empty int
	for i := range results {
		r := &results[i]
		if r.status != "ok" {
			continue
		}
		if r.ipc == nil {
			return nil
		}
		calls++
		if r.ipc.Parks > 0 {
			parked++
		}
		if r.ipc.EmptyWakes > 0 {
			empty++
		}
	}
	if calls == 0 {
		return nil
	}
	scratch := make([]int64, 0, calls)
	return map[string]any{
		"calls": calls, "parked_calls": parked, "empty_wake_calls": empty,
		"send_ns":   results.distribution(scratch, func(r *loadSample) int64 { return r.ipc.SendNS }),
		"wait_ns":   results.distribution(scratch, func(r *loadSample) int64 { return r.ipc.WaitNS }),
		"parked_ns": results.distribution(scratch, func(r *loadSample) int64 { return r.ipc.ParkedNS }),
		"client_ns": results.distribution(scratch, func(r *loadSample) int64 {
			return max(0, r.roundTrip()-r.ipc.SendNS-r.ipc.WaitNS)
		}),
	}
}

func (results loadResults) distribution(scratch []int64, value func(*loadSample) int64) map[string]int64 {
	for i := range results {
		r := &results[i]
		if r.status == "ok" {
			scratch = append(scratch, value(r))
		}
	}
	return distribution(scratch)
}

// Report only the eight slowest successful calls. Keep the original arrival
// index to correlate a burst with queueing and execution on the same calls.
func (results loadResults) slowest(workerTimings bool) []map[string]int64 {
	var top [8]int
	size := 0
	for i := range results {
		r := &results[i]
		if r.status != "ok" {
			continue
		}
		pos := size
		for pos > 0 && results[top[pos-1]].roundTrip() < r.roundTrip() {
			if pos < len(top) {
				top[pos] = top[pos-1]
			}
			pos--
		}
		if pos < len(top) {
			top[pos] = i
			size = min(size+1, len(top))
		}
	}
	out := make([]map[string]int64, 0, size)
	for _, i := range top[:size] {
		r := &results[i]
		row := map[string]int64{"index": int64(i), "round_trip_ns": r.roundTrip(), "start_delay_ns": r.startDelay}
		if r.polls != 0 {
			row["admission_ns"], row["polls"] = r.admission, int64(r.polls)
		} else if workerTimings {
			row["worker_wait_ns"], row["execution_ns"] = r.worker-r.execution, r.execution
		}
		if t := r.ipc; t != nil {
			row["ipc_send_ns"], row["ipc_wait_ns"], row["ipc_parked_ns"] = t.SendNS, t.WaitNS, t.ParkedNS
			row["parks"], row["empty_wakes"] = t.Parks, t.EmptyWakes
		}
		out = append(out, row)
	}
	return out
}

// A phase owns its sample slots. Its clock depends only on the offered
// schedule, even if a previous phase still has requests in flight.
type loadPhase struct {
	name    string
	rate    int
	offset  time.Duration
	results loadResults
}

func (p loadPhase) arrival(i int) time.Duration {
	return time.Duration(i) * time.Second / time.Duration(p.rate)
}

func loadPhases(n, rate, burst int) []loadPhase {
	phases := []loadPhase{{rate: rate, results: make(loadResults, n)}}
	if burst > 0 {
		phases[0].name = "steady"
		phases = append(phases, loadPhase{name: "burst", rate: burst, offset: phases[0].arrival(n), results: make(loadResults, n)})
		phases = append(phases, loadPhase{name: "recovery", rate: rate, offset: phases[1].offset + phases[1].arrival(n), results: make(loadResults, n)})
	}
	return phases
}

// Set up once before sleeping for the first arrival. Hold each in-flight
// slot through output verification. Never drain or reset at a rate change.
func runSchedule(phases []loadPhase, limit int, start time.Time, call func(*loadSample) error) {
	type arrival struct {
		due    time.Time
		sample *loadSample
	}
	jobs := make(chan arrival, limit)
	slots := make(chan struct{}, limit)
	var workers sync.WaitGroup
	for range limit {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for job := range jobs {
				due, r := job.due, job.sample
				r.startDelay = time.Since(due).Nanoseconds()
				err := call(r)
				r.elapsed = time.Since(due).Nanoseconds()
				var refusal *admissionRejectedError
				var network net.Error
				switch {
				case err == nil:
					r.status = "ok"
				case errors.As(err, &refusal):
					r.status = "rejected"
				case errors.As(err, &network) && network.Timeout():
					r.status = "timeout"
				default:
					r.status = "failed"
				}
				<-slots
			}
		}()
	}
	if start.IsZero() {
		start = time.Now()
	}
	for _, phase := range phases {
		base := start.Add(phase.offset)
		for i := range phase.results {
			due := base.Add(phase.arrival(i))
			time.Sleep(time.Until(due))
			r := &phase.results[i]
			r.lag = time.Since(due).Nanoseconds()
			select {
			case slots <- struct{}{}:
				jobs <- arrival{due, r}
			default:
				r.status = "skipped"
			}
		}
	}
	close(jobs)
	workers.Wait()
}

func (p loadPhase) summary() map[string]any {
	results, rate := p.results, p.rate
	n := len(results)
	duration := p.arrival(n)
	period := p.arrival(1)
	counts := map[string]int{"ok": 0, "skipped": 0, "timeout": 0, "rejected": 0, "failed": 0}
	samples := make([]int64, 0, n)
	late := 0
	lateOutcomes := map[string]int{"ok": 0, "timeout": 0, "rejected": 0, "failed": 0}
	for i := range results {
		r := &results[i]
		duration = max(duration, p.arrival(i)+time.Duration(max(r.lag, r.elapsed)))
		counts[r.status]++
		if r.status != "skipped" && r.startDelay > period.Nanoseconds() {
			late++
			lateOutcomes[r.status]++
		}
		samples = append(samples, r.lag)
	}
	report := map[string]any{
		"scheduled": n, "offered_per_second": rate,
		"successes_per_second": float64(counts["ok"]) / duration.Seconds(),
		"outcomes":             counts, "late_starts": late,
		"scheduler_lag_ns": distribution(samples), "late_start_outcomes": lateOutcomes,
	}
	if p.name != "" {
		report["phase"], report["offset_ns"], report["duration_ns"] = p.name, p.offset.Nanoseconds(), p.arrival(n).Nanoseconds()
	}
	samples = samples[:0]
	for _, r := range results {
		if r.status != "skipped" {
			samples = append(samples, r.startDelay)
		}
	}
	if len(samples) > 0 {
		report["start_delay_ns"] = distribution(samples)
	}
	if counts["ok"] > 0 {
		report["scheduled_to_reply_ns"] = results.distribution(samples[:0], func(r *loadSample) int64 { return r.elapsed })
		report["round_trip_ns"] = results.distribution(samples[:0], (*loadSample).roundTrip)
	}
	return report
}
