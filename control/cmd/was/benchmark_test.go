package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"testing"
)

func TestBenchmarkChecksEveryReply(t *testing.T) {
	for _, tc := range []struct{ abi, arg, want, good, bad string }{
		{"i32", "41", "42", "42", "43"},
		{"bytes", "test", "TEST", "TEST", "WRONG"},
		{"wit", "{}", `{"value":9007199254740993,"flag":true}`, `{"flag":true,"value":9007199254740993}`, `{"flag":true,"value":9007199254740992}`},
		{"raw", "00ff", "ff00", "\xff\x00", "\xff\x01"},
	} {
		t.Run(tc.abi, func(t *testing.T) {
			output := tc.good
			client := &http.Client{Transport: cliRT(func(r *http.Request) (*http.Response, error) {
				body := []byte(output)
				content := "application/json"
				if tc.abi == "raw" {
					content = "application/octet-stream"
					data, err := io.ReadAll(r.Body)
					r.Body.Close()
					if err != nil || !bytes.Equal(data, []byte{0, 255}) || r.URL.Path != "/raw/f" {
						t.Fatal("wrong raw request")
					}
				} else {
					envelope := map[string]any{"status": "ok", "elapsed_ns": 3, "execution_ns": 2}
					if tc.abi == "i32" {
						envelope["output"] = json.Number(output)
					} else {
						envelope["output_payload"] = output
					}
					body, _ = json.Marshal(envelope)
				}
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {content}}, Body: io.NopCloser(bytes.NewReader(body))}, nil
			})}
			call, err := prepareCall(client, "f", tc.abi, tc.arg, tc.want, true)
			if err != nil {
				t.Fatal(err)
			}
			var timing invocationResult
			if err = call("shm://worker", &timing); err != nil {
				t.Fatal(err)
			}
			output = tc.bad
			if err = call("shm://worker", &timing); err == nil {
				t.Fatal("accepted incorrect reply after warm-up")
			}
		})
	}
}

func TestRawLoadOutcomesAndNoFabricatedWorkerTimes(t *testing.T) {
	for _, err := range []error{nil, &admissionRejectedError{}, context.DeadlineExceeded, errors.New("bad payload")} {
		report := fixedRate(loadConfig{samples: 1, rate: 1, limit: 1}, func(*invocationResult) error { return err })
		for _, field := range []string{"deadline_misses", "worker_elapsed_ns", "execution_ns", "worker_wait_ns", "outside_worker_ns", "slowest_calls"} {
			if _, ok := report[field]; ok {
				t.Fatalf("reported %s for binary replies", field)
			}
		}
		outcome := "ok"
		if retryable(err) {
			outcome = "rejected"
		} else if errors.Is(err, context.DeadlineExceeded) {
			outcome = "timeout"
		} else if err != nil {
			outcome = "failed"
		}
		if report["outcomes"].(map[string]int)[outcome] != 1 {
			t.Fatal(report)
		}
	}
}

func TestBenchmarkRejectsInvalidExpectations(t *testing.T) {
	for _, args := range [][]string{
		{"-expect", "42", "invoke", "inc", "41"},
		{"-abi", "unsupported", "bench", "inc", "41"},
		{"-abi", "raw", "bench", "upper", "61"},
		{"-abi", "raw", "-expect", "xy", "bench", "upper", "61"},
		{"-abi", "wit", "-expect", "{}{}", "bench", "summary", "{}"},
		{"-preconnect", "bench", "inc", "41"},
		{"-ipc-timing", "-scheduler", "shm://router", "bench", "inc", "41"},
		{"-ipc-timing", "-node", "192.0.2.1:8080", "bench", "inc", "41"},
		{"-ipc-timing", "-rate", "300", "-node", "192.0.2.1:8080", "bench", "inc", "41"},
		{"-burst-rate", "30000", "bench", "inc", "41"},
		{"-rate", "100", "-burst-rate", "100", "bench", "inc", "41"},
		{"-rate", "100", "-burst-rate", "1000001", "bench", "inc", "41"},
		{"-budget-us", "1000", "-expect", "42", "bench", "inc", "41"},
		{"-budget-us", "1000", "-rate", "100", "bench", "inc", "41"},
		{"-rate", "100", "-expect", "42", "-budget-us", "0", "bench", "inc", "41"},
		{"-rate", "100", "-expect", "42", "-budget-us", "9223372036854776", "bench", "inc", "41"},
		{"-rate", "100", "-expect", "42", "-budget-us", "1000", "bench-jobs", "inc", "41"},
		{"-burst-rate", "30000", "-rate", "1", "bench-jobs", "inc", "41"},
		{"-wait-ms", "1", "invoke", "inc", "41"},
		{"-wait-ms", "1001", "job", "adceacf3-0c44-4fa2-8751-0309258b9889"},
		{"-node", "shm://worker", "-wait-ms", "-1", "-expect", "42", "bench-jobs", "inc", "41"},
		{"-node", "shm://worker", "-rate", "-1", "-expect", "42", "bench-jobs", "inc", "41"},
		{"-node", "shm://worker", "-rate", "1", "-in-flight", "33", "-expect", "42", "bench-jobs", "inc", "41"},
	} {
		if err := run(args, io.Discard); err == nil {
			t.Errorf("accepted %v", args)
		}
	}
}

func TestSlowestRoundTripsKeepPairedTimings(t *testing.T) {
	results := make(loadResults, 12)
	for i := range results {
		results[i] = loadSample{status: "ok", elapsed: int64(i) * 100, worker: int64(i) * 2, execution: int64(i)}
	}
	results[11].status = "failed"
	results[10].startDelay = 100
	results[8].startDelay = 799
	top := results.slowest(true)
	if len(top) != 8 {
		t.Fatal(top)
	}
	for i, index := range []int64{9, 10, 7, 6, 5, 4, 3, 2} {
		r := top[i]
		if r["index"] != index || r["worker_wait_ns"] != index || r["execution_ns"] != index ||
			r["round_trip_ns"]+r["start_delay_ns"] != index*100 {
			t.Fatal(top)
		}
	}
}

func TestJobBenchmarkChecksResultAndDoesNotResubmit(t *testing.T) {
	const id = "adceacf3-0c44-4fa2-8751-0309258b9889"
	for _, problem := range []string{"", "identity", "interrupted", "output", "lost reply"} {
		t.Run(problem, func(t *testing.T) {
			submitted, reads := 0, 0
			client := &http.Client{Transport: cliRT(func(r *http.Request) (*http.Response, error) {
				status := http.StatusAccepted
				record := jobReply{ID: id, Node: "worker", Function: "f", Status: "queued", Revision: "r1"}
				switch r.URL.Path {
				case "/async/f":
					submitted++
					r.Body.Close()
					if problem == "lost reply" {
						return nil, io.ErrUnexpectedEOF
					}
				case "/jobs/f/" + id:
					if r.URL.RawQuery != "wait_ms=10" {
						t.Error("missing scoped wait parameter")
					}
					status = http.StatusOK
					reads++
					if reads > 1 {
						value := int32(42)
						record.Status, record.Output = "ok", &value
						switch problem {
						case "identity":
							record.Revision = "r2"
						case "interrupted":
							record.Status = "interrupted"
						case "output":
							value++
						}
					}
				default:
					t.Fatalf("unexpected path %s", r.URL.Path)
				}
				body, _ := json.Marshal(record)
				return &http.Response{StatusCode: status, Body: io.NopCloser(bytes.NewReader(body))}, nil
			})}
			admit, elapsed, polls, err := timeJob(client, "shm://worker", "f", 41, 42, true, 10)
			if submitted != 1 || (err == nil) != (problem == "") {
				t.Fatalf("submissions %d, error %v", submitted, err)
			}
			if err == nil && (polls != 2 || elapsed < admit) {
				t.Fatal("inconsistent time to result")
			}
		})
	}
}
