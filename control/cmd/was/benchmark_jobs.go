package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/urfave/cli/v2"

	"was/control/internal/local"
	"was/control/internal/usage"
)

type jobReply struct {
	ID       string `json:"job_id"`
	Node     string
	Function string
	Status   string
	Revision string
	Output   *int32
}

// Time one accepted job through a verified terminal read. Never resubmit an
// ambiguous request. Poll the same worker, including when using the proxy.
func timeJob(client *http.Client, host, name string, input, expected int64, scoped bool, waitMS int) (int64, int64, int, error) {
	start := time.Now()
	body, err := asyncInvoke(client, host, name, input)
	if err != nil {
		return 0, 0, 0, err
	}
	var queued jobReply
	if json.Unmarshal(body, &queued) != nil || queued.Status != "queued" || queued.Node == "" ||
		queued.Function != name || !uuidPattern.MatchString(queued.ID) {
		return 0, 0, 0, errors.New("invalid job admission")
	}
	admission := time.Since(start).Nanoseconds()
	path := queued.ID
	if scoped {
		path = name + "/" + path
	}
	polls := 0
	for time.Since(start) < 12*time.Second {
		polls++
		data, err := getJob(client, host, path, waitMS)
		if err != nil {
			return 0, 0, polls, err
		}
		var result jobReply
		if json.Unmarshal(data, &result) != nil || result.ID != queued.ID || result.Function != name ||
			result.Node != queued.Node || result.Revision != queued.Revision {
			return 0, 0, polls, errors.New("inconsistent job response")
		}
		if result.Status == "queued" {
			if polls >= 4 {
				time.Sleep(time.Millisecond)
			}
			continue
		}
		if result.Status == "queue_timeout" {
			return 0, 0, polls, fmt.Errorf("job %s queue timeout: %w", queued.ID, context.DeadlineExceeded)
		}
		if result.Status != "ok" || result.Output == nil || int64(*result.Output) != expected {
			return 0, 0, polls, fmt.Errorf("job %s failed output check with status %q", queued.ID, result.Status)
		}
		return admission, time.Since(start).Nanoseconds(), polls, nil
	}
	return 0, 0, polls, fmt.Errorf("job %s still pending after 12s: %w", queued.ID, context.DeadlineExceeded)
}

func benchmarkJobs(c *cli.Context, client *http.Client, tr *local.Transport, host string, input int64, scoped bool) error {
	n, name := c.Int("n"), c.Args().First()
	expected, err := strconv.ParseInt(c.String("expect"), 10, 32)
	if err != nil || n < 1 || n > 1000000 {
		return errors.New("bench-jobs requires an integer -expect and 1 <= n <= 1000000")
	}
	rate, limit := c.Int("rate"), c.Int("in-flight")
	if rate < 0 || rate > 1000000 || limit < 1 || limit > 32 || (rate == 0 && c.IsSet("in-flight")) {
		return errors.New("fixed-rate bench-jobs requires rate 1..1000000 and in-flight 1..32")
	}
	plan, err := prepareLoad(c, tr, host, rate, limit)
	if err != nil {
		return err
	}
	waitMS := c.Int("wait-ms")
	if !c.IsSet("wait-ms") {
		waitMS = 10
	}
	_, warmup, _, err := timeJob(client, host, name, input, expected, scoped, waitMS)
	if err != nil {
		return err
	}
	if rate > 0 {
		warmConnects := tr.TakeConnectStats()
		if err := plan.ready(); err != nil {
			return err
		}
		before, _, usageErr := usage.Read()
		phases := loadPhases(n, rate, 0)
		runSchedule(phases, limit, plan.arrival, func(r *loadSample) error {
			var callErr error
			r.admission, _, r.polls, callErr = timeJob(client, host, name, input, expected, scoped, waitMS)
			return callErr
		})
		report, results := phases[0].summary(), phases[0].results
		if after, peak, err := usage.Read(); err == nil && usageErr == nil {
			report["client_cpu_seconds"], report["client_peak_rss_bytes"] = after-before, peak
		}
		plan.connections(c, tr, host, warmConnects, report)
		report["host"], report["function"], report["output_checked"], report["warmup_ns"] = host, name, true, warmup
		if report["round_trip_ns"] != nil {
			report["admission_ns"] = results.distribution(make([]int64, 0, n), func(r *loadSample) int64 { return r.admission })
			report["time_to_result_ns"] = report["round_trip_ns"]
			report["slowest_calls"] = results.slowest(false)
		}
		polls := 0
		for i := range results {
			polls += results[i].polls
		}
		report["polls"] = polls
		report["wait_ms"] = waitMS
		return json.NewEncoder(c.App.Writer).Encode(report)
	}
	admission, total := make([]int64, n), make([]int64, n)
	polls := 0
	for i := range admission {
		var reads int
		admission[i], total[i], reads, err = timeJob(client, host, name, input, expected, scoped, waitMS)
		if err != nil {
			return err
		}
		polls += reads
	}
	return json.NewEncoder(c.App.Writer).Encode(map[string]any{
		"function": name, "host": host, "samples": n, "output_checked": true, "warmup_ns": warmup,
		"admission_ns": distribution(admission), "time_to_result_ns": distribution(total), "polls": polls, "wait_ms": waitMS,
	})
}
