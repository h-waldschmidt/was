package main

import (
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"slices"
	"time"

	"github.com/urfave/cli/v2"

	"was/control/internal/local"
	"was/control/internal/usage"
)

func benchmark(c *cli.Context, client *http.Client, tr *local.Transport, dest *placement) error {
	host, scheds := dest.host, dest.schedulers
	name, n, rate, limit := c.Args().First(), c.Int("n"), c.Int("rate"), c.Int("in-flight")
	if n < 1 || n > 1000000 {
		return errors.New("bench requires 1 <= n <= 1000000")
	}
	if rate < 0 || rate > 1000000 || limit < 1 || limit > 32 || (rate > 0 && len(scheds) > 0) {
		return errors.New("fixed-rate bench requires a direct or proxy endpoint, rate 1..1000000 and in-flight 1..32")
	}
	burstRate := c.Int("burst-rate")
	budget := c.Int64("budget-us")
	if c.IsSet("budget-us") && (rate == 0 || !c.IsSet("expect") || budget < 1 || budget > math.MaxInt64/1000) {
		return errors.New("-budget-us requires a positive microsecond duration, -rate and -expect")
	}
	if c.IsSet("burst-rate") && (rate == 0 || burstRate <= rate || burstRate > 1000000) {
		return errors.New("-burst-rate must exceed a positive -rate and be at most 1000000")
	}
	abi := "i32"
	if c.Bool("ipc-timing") {
		if len(scheds) > 0 || !local.Valid(host) {
			return errors.New("-ipc-timing requires a local worker or proxy without placement leases")
		}
		tr.MeasureIPC = true
	}
	if c.IsSet("abi") {
		abi = c.String("abi")
	}
	call, err := prepareCall(client, dest.function, abi, c.Args().Get(1), c.String("expect"), c.IsSet("expect"))
	if err != nil {
		return err
	}
	plan, err := prepareLoad(c, tr, host, rate, limit)
	if err != nil {
		return err
	}
	// Only serial invocations can use a placement lease. Fixed-rate calls
	// share immutable input and each worker owns its result.
	invoke := func(t *invocationResult) error {
		return dest.invoke(func(endpoint string) error { return call(endpoint, t) })
	}
	if len(scheds) > 0 {
		if err := dest.renew(""); err != nil {
			return err
		}
	}
	start := time.Now()
	var timing invocationResult
	if err := invoke(&timing); err != nil {
		return err
	}
	warmNS := time.Since(start).Nanoseconds()
	warmConnects := tr.TakeConnectStats()
	if err := plan.ready(); err != nil {
		return err
	}
	before, _, usageErr := usage.Read()
	var report map[string]any
	if rate > 0 {
		report = fixedRate(loadConfig{
			samples: n, rate: rate, limit: limit, burstRate: burstRate,
			start: plan.arrival, workerTimings: abi != "raw", budgetNS: budget * 1000,
		}, invoke)
		report["function"], report["host"] = name, host
		plan.connections(c, tr, host, warmConnects, report)
	} else {
		samples := make([]int64, n)
		// Only diagnostics retain per-call metadata. Keep it in arrival
		// order since benchSummary sorts the round-trip samples in place.
		var details loadResults
		if tr.MeasureIPC {
			details = make(loadResults, n)
		}
		var elapsed, execution []int64
		if abi != "raw" {
			elapsed, execution = make([]int64, n), make([]int64, n)
		}
		counts := make(map[string]int)
		for i := range samples {
			start := time.Now()
			if err := invoke(&timing); err != nil {
				return err
			}
			samples[i] = time.Since(start).Nanoseconds()
			if details != nil {
				details[i] = loadSample{status: "ok", elapsed: samples[i], ipc: timing.ipc,
					worker: timing.Elapsed, execution: timing.Execution}
			}
			if abi != "raw" {
				elapsed[i], execution[i] = timing.Elapsed, timing.Execution
			}
			counts[dest.host]++
		}
		report = benchSummary(name, samples, counts, len(scheds) > 0)
		if details != nil {
			ipc := details.ipcReport()
			if ipc == nil {
				return errors.New("missing local IPC timing")
			}
			report["ipc"] = ipc
			report["slowest_calls"] = details.slowest(abi != "raw")
		}
		if abi != "raw" {
			report["worker_elapsed_ns"], report["execution_ns"] = distribution(elapsed), distribution(execution)
		}
	}
	if after, peak, err := usage.Read(); err == nil && usageErr == nil {
		report["client_cpu_seconds"], report["client_peak_rss_bytes"] = after-before, peak
	}
	report["warmup_ns"], report["abi"], report["output_checked"] = warmNS, abi, c.IsSet("expect")
	if c.IsSet("build") {
		report["sha256"] = c.String("build")
		if c.IsSet("contract") {
			report["contract_sha256"] = c.String("contract")
		}
	}
	return json.NewEncoder(c.App.Writer).Encode(report)
}

// Nearest-rank percentile on nonempty sorted samples.
func percentile(samples []int64, p int) int64 {
	return samples[(len(samples)*p-1)/100]
}

func distribution(samples []int64) map[string]int64 {
	slices.Sort(samples)
	return map[string]int64{
		"p50":   percentile(samples, 50),
		"p95":   percentile(samples, 95),
		"p99":   percentile(samples, 99),
		"p99.9": samples[(len(samples)*999-1)/1000],
		"max":   samples[len(samples)-1],
	}
}

func benchSummary(name string, samples []int64, counts map[string]int, leased bool) map[string]any {
	summary := map[string]any{
		"function": name, "samples": len(samples),
		"round_trip_ns": distribution(samples),
	}
	if len(counts) == 1 {
		for host := range counts {
			summary["host"] = host
		}
	}
	if leased {
		summary["via"] = "lease"
		summary["samples_by_host"] = counts
	}
	return summary
}

// Both generators use the same monotonic start and attachment accounting.
type loadPlan struct {
	arrival    time.Time
	preconnect local.ConnectStats
}

func prepareLoad(c *cli.Context, tr *local.Transport, host string, rate, limit int) (loadPlan, error) {
	var plan loadPlan
	if c.IsSet("start-at") {
		now := time.Now()
		delay := time.UnixMilli(c.Int64("start-at")).Sub(now)
		if rate == 0 || delay <= 0 || delay > time.Minute {
			return plan, errors.New("-start-at requires a fixed rate and a start within the next minute")
		}
		// Convert once. All subsequent intervals use the monotonic clock.
		plan.arrival = now.Add(delay)
	}
	if c.Bool("preconnect") {
		if rate == 0 {
			return plan, errors.New("-preconnect requires a fixed-rate bench")
		}
		if err := tr.Preconnect(host, limit); err != nil {
			return plan, err
		}
		plan.preconnect = tr.TakeConnectStats()
	}
	return plan, nil
}

func (p loadPlan) ready() error {
	if !p.arrival.IsZero() && time.Until(p.arrival) <= 0 {
		return errors.New("benchmark warm-up missed -start-at")
	}
	return nil
}

func (p loadPlan) connections(c *cli.Context, tr *local.Transport, host string, warmConnects local.ConnectStats, report map[string]any) {
	if local.Valid(host) {
		report["warmup_connect"], report["load_connect"] = warmConnects, tr.TakeConnectStats()
		if c.Bool("preconnect") {
			report["preconnect"] = p.preconnect
		}
	}
}
