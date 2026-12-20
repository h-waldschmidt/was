package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/urfave/cli/v2"

	"was/control/internal/artifact"
	"was/control/internal/identity"
	"was/control/internal/local"
)

type authTransport struct {
	base       http.RoundTripper
	token      string
	adminToken string
	trace      bool
}

func (a authTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	token := a.token
	if (r.Method == http.MethodPost && (r.URL.Path == "/functions" || r.URL.Path == "/nodes/drain" || r.URL.Path == "/nodes/remove")) ||
		strings.HasPrefix(r.URL.Path, "/functions/") {
		token = a.adminToken
	}
	auth := token != "" && r.URL.Scheme != "shm" && r.URL.Path != "/health"
	if auth || a.trace {
		req := r.Clone(r.Context())
		if auth {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if a.trace {
			var ids [24]byte
			if _, err := rand.Read(ids[:]); err != nil {
				return nil, err
			}
			req.Header.Set("Traceparent", fmt.Sprintf("00-%x-%x-01", ids[:16], ids[16:]))
		}
		return a.base.RoundTrip(req)
	}
	return a.base.RoundTrip(r)
}

func (a authTransport) CloseIdleConnections() {
	if c, ok := a.base.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}

func asyncInvoke(client *http.Client, host, name string, input int64) ([]byte, error) {
	body := fmt.Sprintf(`{"input":%d}`, input)
	resp, err := client.Post(local.Base(host)+"/async/"+name, "application/json", strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusServiceUnavailable && resp.Header.Get("Was-Admission") == "rejected" {
		return nil, &admissionRejectedError{status: resp.Status, body: string(data)}
	}
	if resp.StatusCode != 202 {
		return nil, fmt.Errorf("%s: %s", resp.Status, bytes.TrimSpace(data))
	}
	return data, nil
}

var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func getJob(client *http.Client, host, id string, waitMS int) ([]byte, error) {
	endpoint := local.Base(host) + "/jobs/" + id
	if waitMS != 0 {
		endpoint += "?wait_ms=" + strconv.Itoa(waitMS)
	}
	resp, err := client.Get(endpoint)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("%s: %s", resp.Status, bytes.TrimSpace(data))
	}
	return data, nil
}

type invocationResult struct {
	ipc            *local.ExchangeTiming
	Output         *int32  `json:"output"`
	OutputPayload  *string `json:"output_payload"`
	DeadlineMissed bool    `json:"deadline_missed"`
	Status         string
	Elapsed        int64 `json:"elapsed_ns"`
	Execution      int64 `json:"execution_ns"`
}

func responseError(resp *http.Response, data []byte, raw bool) error {
	if local.RejectedBeforeDispatch(resp) {
		if resp.StatusCode == http.StatusNotFound {
			return &missingFunctionError{status: resp.Status}
		}
		return &admissionRejectedError{status: resp.Status, body: string(data)}
	}
	message := resp.Status
	if !raw {
		message += ": " + string(data)
	}
	if resp.StatusCode == http.StatusGatewayTimeout {
		return fmt.Errorf("%s: %w", message, context.DeadlineExceeded)
	}
	return errors.New(message)
}

func request(client *http.Client, host, cmd, function string, input int64, payload *string, timing *invocationResult) ([]byte, error) {
	base := local.Base(host) + "/"
	var resp *http.Response
	var err error
	if function == "" {
		resp, err = client.Get(base + cmd)
	} else if payload != nil {
		raw, merr := json.Marshal(map[string]string{"payload": *payload})
		if merr != nil {
			return nil, merr
		}
		resp, err = client.Post(base+"invoke/"+function, "application/json", bytes.NewReader(raw))
	} else {
		body := fmt.Sprintf(`{"input":%d}`, input)
		resp, err = client.Post(base+"invoke/"+function, "application/json", strings.NewReader(body))
	}
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := local.ReadBody(resp.Body, resp.ContentLength, 4<<20+1)
	if err != nil {
		return nil, err
	}
	if len(data) > 4<<20 {
		return nil, fmt.Errorf("response exceeds 4 MiB")
	}
	if resp.StatusCode != http.StatusOK {
		return nil, responseError(resp, data, false)
	}
	if function != "" {
		if timing == nil {
			timing = new(invocationResult)
		}
		*timing = invocationResult{Elapsed: -1, Execution: -1}
		if json.Unmarshal(data, timing) != nil || timing.Status != "ok" {
			return nil, fmt.Errorf("unexpected invocation result: %s", data)
		}
		if cmd == "bench" {
			timing.ipc = local.Timing(resp)
		}
	}
	return data, nil
}

func rawCall(client *http.Client, route *placement, name string, in io.Reader, out io.Writer) error {
	const limit = 64 << 10
	body, err := io.ReadAll(io.LimitReader(in, limit+1))
	if err != nil {
		return err
	}
	if len(body) > limit {
		return fmt.Errorf("payload exceeds 64 KiB")
	}
	var data []byte
	err = route.invoke(func(host string) error {
		var callErr error
		data, callErr = rawRequest(client, host, name, body, nil)
		return callErr
	})
	if err != nil {
		return err
	}
	_, err = out.Write(data)
	return err
}

func rawRequest(client *http.Client, host, name string, body []byte, timing *invocationResult) ([]byte, error) {
	const limit = 64 << 10
	resp, err := client.Post(local.Base(host)+"/raw/"+name, "application/octet-stream", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := local.ReadBody(resp.Body, resp.ContentLength, limit+1)
	if err != nil {
		return nil, err
	}
	if len(data) > limit {
		return nil, errors.New("response exceeds 64 KiB")
	}
	if resp.StatusCode != http.StatusOK {
		return nil, responseError(resp, data, true)
	}
	if resp.Header.Get("Content-Type") != "application/octet-stream" {
		return nil, errors.New("unexpected raw response type")
	}
	if timing != nil {
		*timing = invocationResult{ipc: local.Timing(resp)}
	}
	return data, nil
}

func command(name, args, usage string) *cli.Command {
	return &cli.Command{Name: name, ArgsUsage: args, Usage: usage, SkipFlagParsing: true, Action: execute}
}

func run(args []string, out io.Writer) error {
	app := &cli.App{Name: "was", Usage: "Deploy and invoke WebAssembly functions", Writer: out, ErrWriter: out, Flags: []cli.Flag{
		&cli.BoolFlag{Name: "trace", Usage: "generate a W3C trace ID for each request"},
		&cli.StringFlag{Name: "build", Usage: "require the exact module SHA-256 for invoke, call, raw or bench"},
		&cli.StringFlag{Name: "contract", Usage: "also require this contract SHA-256 (requires -build)"},
		&cli.StringFlag{Name: "nodes", Value: "shm://a", Usage: "comma-separated replicas (shm://NAME or remote IP:port)"},
		&cli.StringFlag{Name: "node", Value: "", Usage: "target shm://NAME or remote IP:port overriding -nodes"},
		&cli.StringFlag{Name: "worker", Usage: "private worker name for scoped deployments, jobs and traces"},
		&cli.BoolFlag{Name: "operator", Usage: "use WAS_OPERATOR_TOKEN for a named worker deployment or deletion"},
		&cli.StringFlag{Name: "scheduler", Value: "", Usage: "placement scheduler (shm://NAME or remote IP:port) for leased direct calls"},
		&cli.Int64Flag{Name: "start-at", Usage: "first fixed-rate arrival in Unix milliseconds (after warm-up)"},
		&cli.BoolFlag{Name: "preconnect", Usage: "attach all local handles before a fixed-rate bench"},
		&cli.BoolFlag{Name: "ipc-timing", Usage: "measure IPC send, wait and park times for a local worker or proxy bench"},
		&cli.StringFlag{Name: "expect", Usage: "check bench responses or the rollout probe (i32, text, WIT JSON or raw hex for bench)"},
		&cli.StringFlag{Name: "apply-plan", Usage: "apply a reviewed rollout plan ID, otherwise preview only"},
		&cli.StringFlag{Name: "reconcile", Usage: "resume a rollout from a saved preview, keeping replicas already at the target build"},
		&cli.IntFlag{Name: "max-slots", Usage: "maximum total active function concurrency across rollout targets (1..512)"},
		&cli.IntFlag{Name: "batch-size", Usage: "stop a rollout pass after updating this many workers (1..32)"},
		&cli.IntFlag{Name: "burst-rate", Usage: "bench three consecutive phases of n calls at rate, burst-rate and rate"},
		&cli.Int64Flag{Name: "budget-us", Usage: "score every fixed-rate bench arrival against a scheduled-to-reply budget in microseconds (requires -expect)"},
		&cli.IntFlag{Name: "rate", Usage: "bench arrivals per second (zero for serial calls)"},
		&cli.IntFlag{Name: "in-flight", Value: 8, Usage: "maximum outstanding fixed-rate calls"},
		&cli.IntFlag{Name: "wait-ms", Usage: "maximum wait for a queued result, 0..1000 ms (job defaults to 0, bench-jobs to 10)"},
		&cli.IntFlag{Name: "n", Value: 1000, Usage: "timed calls after one warm-up (bench, bench-jobs)"},
		&cli.StringFlag{Name: "class", Value: "best_effort", Usage: "execution class for deploy (best_effort or rt)"},
		&cli.Uint64Flag{Name: "deadline-us", Value: 0, Usage: "deadline in microseconds for deploy (required for rt)"},
		&cli.Uint64Flag{Name: "max-queue-us", Usage: "skip execution after this many microseconds in the worker queue"},
		&cli.Uint64Flag{Name: "fuel", Value: 0, Usage: "fuel budget per invocation for deploy (optional)"},
		&cli.BoolFlag{Name: "stateful", Usage: "retain core module state after successful calls (deploy, concurrency 1)"},
		&cli.BoolFlag{Name: "create-only", Usage: "deploy only if this name has no active function"},
		&cli.StringFlag{Name: "if-revision", Usage: "deploy only over the specified active revision UUID"},
		&cli.BoolFlag{Name: "require-same-interface", Usage: "deploy only with unchanged ABI, declared schema, state mode and trigger"},
		&cli.Uint64Flag{Name: "concurrency", Value: 1, Usage: "concurrent worker instances per function for deploy (1..16)"},
		&cli.StringFlag{Name: "lang", Value: "rust", Usage: "template language for init (rust, cpp, or tinygo)"},
		&cli.StringFlag{Name: "abi", Value: "bytes", Usage: "guest ABI for init, pipeline or bench (bench supports i32, bytes, wit, raw)"},
	}, Commands: []*cli.Command{
		command("invoke", "NAME INPUT", "Invoke an integer function"),
		command("async", "NAME INPUT", "Submit an asynchronous integer call"),
		command("bench", "NAME INPUT", "Benchmark warm invocations"),
		command("bench-jobs", "NAME INPUT", "Measure integer job admission and time to checked result (-expect required)"),
		command("raw", "NAME", "Read bytes from stdin and write the result to stdout"),
		command("call", "NAME PAYLOAD", "Pass UTF-8 text or JSON to a byte function"),
		command("pipeline", "FN1,FN2 INPUT", "Run a chain of functions on one worker"),
		command("job", "[NAME] ID", "Fetch an asynchronous result"),
		command("deploy", "NAME FILE.wasm", "Install or replace a function"),
		command("rollout", "NAME FILE.wasm INPUT", "Preview or apply an ordered module update with -nodes and -expect"),
		command("delete", "NAME", "Remove a function"),
		command("revisions", "NAME", "List saved worker revisions, newest first"),
		command("rollback", "NAME REVISION", "Activate a saved worker revision"),
		command("init", "NAME", "Create a standalone guest project"),
		command("pull", "REF FILE.wasm", "Download a WebAssembly module or component"),
		command("logs", "[NAME]", "Print recent traces as JSON lines"),
		command("describe", "NAME", "Inspect function ABI and optional schemas"),
		command("list", "", "List deployed functions and their interfaces"),
		command("health", "", "Check worker readiness"),
		command("metrics", "", "Print Prometheus metrics"),
		command("traces", "[NAME]", "Inspect the invocation trace ring"),
		command("nodes", "", "List registered workers"),
		command("drain", "ADDRESS", "Stop new scheduler placements and inspect outstanding leases"),
		command("resume", "ADDRESS", "Resume scheduler routing to a drained worker"),
		command("remove-worker", "ADDRESS", "Remove a drained and expired dynamic scheduler member"),
		command("leases", "", "Inspect periodic leases"),
	}, Action: func(c *cli.Context) error {
		if c.NArg() != 0 {
			return fmt.Errorf("unknown command %q", c.Args().First())
		}
		return cli.ShowAppHelp(c)
	}}
	return app.Run(append([]string{"was"}, args...))
}

func execute(c *cli.Context) error {
	out := c.App.Writer
	cmd := c.Command.Name
	name := c.Args().First()
	if name == "--help" || name == "-h" {
		return cli.ShowSubcommandHelp(c)
	}
	var input int64
	var payload *string
	var pin artifact.Pin
	if c.IsSet("build") || c.IsSet("contract") {
		if cmd != "invoke" && cmd != "call" && cmd != "raw" && cmd != "bench" {
			return errors.New("-build and -contract apply only to invoke, call, raw and bench")
		}
		pin = artifact.Pin{SHA256: c.String("build"), Contract: c.String("contract")}
		if !artifact.ValidDigest(pin.SHA256) || (c.IsSet("contract") && !artifact.ValidDigest(pin.Contract)) {
			return errors.New("expected -build SHA256 and optional -contract SHA256 with 64 lowercase hex digits each")
		}
	}
	if c.IsSet("wait-ms") && ((cmd != "job" && cmd != "bench-jobs") || c.Int("wait-ms") < 0 || c.Int("wait-ms") > 1000) {
		return errors.New("-wait-ms requires job or bench-jobs and 0..1000 milliseconds")
	}
	if cmd != "bench" && cmd != "bench-jobs" && (c.IsSet("start-at") || c.IsSet("preconnect") || c.IsSet("rate") || c.IsSet("in-flight")) {
		return errors.New("-start-at, -preconnect, -rate and -in-flight apply only to bench and bench-jobs")
	}
	if c.IsSet("expect") && cmd != "bench" && cmd != "bench-jobs" && cmd != "rollout" {
		return errors.New("-expect applies only to bench, bench-jobs and rollout")
	}
	if (c.IsSet("apply-plan") || c.IsSet("reconcile") || c.IsSet("max-slots") || c.IsSet("batch-size")) && cmd != "rollout" {
		return errors.New("-apply-plan, -reconcile, -max-slots and -batch-size apply only to rollout")
	}
	if (c.IsSet("ipc-timing") || c.IsSet("burst-rate") || c.IsSet("budget-us")) && cmd != "bench" {
		return errors.New("-ipc-timing, -burst-rate and -budget-us apply only to bench")
	}
	if c.IsSet("stateful") && cmd != "deploy" {
		return errors.New("-stateful applies only to deploy")
	}
	if (c.IsSet("create-only") || c.IsSet("if-revision") || c.IsSet("require-same-interface")) && cmd != "deploy" {
		return errors.New("-create-only, -if-revision and -require-same-interface apply only to deploy")
	}
	var wasmPath string
	var jobID string
	worker := c.String("worker")
	id, server := os.Getenv("WAS_SPIFFE_ID"), os.Getenv("WAS_SPIFFE_SERVER_ID")
	workload := id != "" || server != ""
	operator := c.Bool("operator")
	var operatorToken string
	if operator {
		target := c.String("node")
		if workload || os.Getenv("WAS_AUTH_TOKEN") != "" || os.Getenv("WAS_ADMIN_TOKEN") != "" {
			return errors.New("-operator cannot be combined with workload or shared credentials")
		}
		if (cmd != "deploy" && cmd != "delete") || !local.Valid("shm://"+worker) ||
			!strings.HasPrefix(target, "https://") || !local.Remote(target) || c.IsSet("scheduler") || c.IsSet("nodes") {
			return errors.New("-operator requires deploy or delete with -worker NAME and one -node https://IP:port")
		}
		operatorToken = os.Getenv("WAS_OPERATOR_TOKEN")
		if operatorToken == "" {
			return errors.New("-operator requires WAS_OPERATOR_TOKEN")
		}
	}
	switch cmd {
	case "async", "job", "bench-jobs", "deploy", "delete", "logs", "traces":
		if workload && !local.Valid("shm://"+worker) {
			return errors.New("SPIFFE requires -worker NAME for this operation")
		}
		if !workload && !operator && c.IsSet("worker") {
			return errors.New("-worker requires SPIFFE or -operator")
		}
	default:
		if c.IsSet("worker") {
			return fmt.Errorf("-worker does not apply to %s", cmd)
		}
	}
	var pipeSteps []string
	var pipeArg string
	validFn := regexp.MustCompile(`^[a-zA-Z0-9_.-]{1,64}$`)
	switch cmd {
	case "pipeline":
		if c.NArg() != 2 {
			return fmt.Errorf("expected comma-separated FN1,FN2 and INPUT/PAYLOAD")
		}
		pipeSteps = strings.Split(name, ",")
		for _, s := range pipeSteps {
			if s == "." || s == ".." || !validFn.MatchString(s) {
				return fmt.Errorf("invalid function name %q in pipeline", s)
			}
		}
		pipeArg = c.Args().Get(1)
	case "invoke", "async", "bench", "bench-jobs":
		if c.NArg() != 2 || name == "." || name == ".." || !validFn.MatchString(name) {
			return fmt.Errorf("expected NAME and i32 INPUT")
		}
		var err error
		if cmd == "bench" {
			break
		}
		if cmd == "bench-jobs" && (c.String("node") == "" || c.IsSet("abi")) {
			return errors.New("bench-jobs requires -node and accepts only integer jobs without -abi")
		}
		input, err = strconv.ParseInt(c.Args().Get(1), 10, 32)
		if err != nil {
			return err
		}
	case "call":
		if c.NArg() != 2 || name == "." || name == ".." || !validFn.MatchString(name) {
			return fmt.Errorf("expected NAME and string PAYLOAD")
		}
		p := c.Args().Get(1)
		payload = &p
	case "job":
		if workload {
			if c.NArg() != 2 || !validFn.MatchString(name) || name == "." || name == ".." {
				return errors.New("expected job NAME UUID")
			}
			jobID = c.Args().Get(1)
		} else {
			if c.NArg() != 1 {
				return errors.New("expected job UUID")
			}
			jobID = name
		}
		if !uuidPattern.MatchString(jobID) {
			return fmt.Errorf("invalid job ID %q", jobID)
		}
		if workload {
			jobID = name + "/" + jobID
		}
		// Results live only on the worker that accepted the job.
		if c.String("node") == "" && strings.Contains(c.String("nodes"), ",") {
			return fmt.Errorf("job requires -node when -nodes lists multiple replicas")
		}
	case "rollout":
		if c.IsSet("max-slots") && (c.Int("max-slots") < 1 || c.Int("max-slots") > 512) {
			return errors.New("-max-slots must be 1..512")
		}
		if c.IsSet("batch-size") && (!c.IsSet("apply-plan") || c.Int("batch-size") < 1 || c.Int("batch-size") > 32) {
			return errors.New("-batch-size requires -apply-plan and 1..32 workers")
		}
		if c.IsSet("reconcile") && c.String("reconcile") == "" {
			return errors.New("-reconcile requires the original preview file")
		}
		if c.NArg() != 3 || !validFn.MatchString(name) || name == "." || name == ".." {
			return errors.New("expected NAME, FILE.wasm and probe input")
		}
		if workload || !c.IsSet("nodes") || !c.IsSet("expect") || c.IsSet("node") || c.IsSet("scheduler") {
			return errors.New("rollout requires -expect and explicit -nodes with direct access")
		}
		for _, flag := range []string{"class", "deadline-us", "max-queue-us", "fuel", "concurrency", "abi"} {
			if c.IsSet(flag) {
				return fmt.Errorf("rollout preserves the existing configuration and ABI, omit -%s", flag)
			}
		}
	case "deploy":
		if c.NArg() != 2 || name == "." || name == ".." || !validFn.MatchString(name) {
			return fmt.Errorf("expected NAME and FILE.wasm")
		}
		if c.IsSet("if-revision") && !uuidPattern.MatchString(c.String("if-revision")) {
			return errors.New("-if-revision requires a revision UUID")
		}
		if c.Bool("create-only") && (c.IsSet("if-revision") || c.Bool("require-same-interface")) {
			return errors.New("-create-only conflicts with replacement conditions")
		}
		wasmPath = c.Args().Get(1)
	case "revisions", "rollback":
		if workload || (c.String("node") == "" && strings.Contains(c.String("nodes"), ",")) {
			return fmt.Errorf("%s requires one direct worker and local or admin access", cmd)
		}
		if name == "." || name == ".." || !validFn.MatchString(name) {
			return errors.New("expected a function name")
		}
		if cmd == "revisions" && c.NArg() != 1 {
			return errors.New("expected NAME")
		}
		if cmd == "rollback" && (c.NArg() != 2 || !uuidPattern.MatchString(c.Args().Get(1))) {
			return errors.New("expected NAME and revision UUID")
		}
	case "delete", "describe", "raw":
		if c.NArg() != 1 || name == "." || name == ".." || !validFn.MatchString(name) {
			return fmt.Errorf("expected NAME")
		}
	case "init":
		if c.NArg() != 1 {
			return fmt.Errorf("expected NAME")
		}
		if err := initProject(".", name, c.String("lang"), c.String("abi")); err != nil {
			return err
		}
		_, err := fmt.Fprintf(out, "initialized %s (%s, %s ABI)\n", name, c.String("lang"), c.String("abi"))
		return err
	case "pull":
		if c.NArg() != 2 {
			return fmt.Errorf("expected REF (https://... or oci://...) and OUTPUT.wasm")
		}
		n, err := pullWasm(nil, name, c.Args().Get(1))
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(out, "pulled %d bytes to %s\n", n, c.Args().Get(1))
		return err
	case "logs", "traces":
		if workload && c.NArg() != 1 {
			return fmt.Errorf("SPIFFE requires %s NAME", cmd)
		}
		if c.NArg() > 1 || (cmd == "traces" && !workload && c.NArg() != 0) {
			return fmt.Errorf("unexpected arguments for %s", cmd)
		}
		if c.NArg() == 1 && (name == "." || name == ".." || !validFn.MatchString(name)) {
			return fmt.Errorf("invalid function name %q", name)
		}
	case "drain", "resume", "remove-worker":
		if c.NArg() != 1 || (!local.Valid(name) && !local.Remote(name)) || c.String("node") == "" || c.IsSet("nodes") || c.IsSet("scheduler") || workload {
			return fmt.Errorf("%s requires -node SCHEDULER and one registered worker address", cmd)
		}
	case "list", "health", "metrics", "nodes", "leases":
		if c.NArg() != 0 {
			return fmt.Errorf("%s takes no arguments", cmd)
		}
	default:

		return fmt.Errorf("unknown command %q", cmd)
	}
	remoteTr, err := local.NewRemoteTransport(16)
	if err != nil {
		return err
	}
	if workload {
		if !strings.HasPrefix(c.String("node"), "https://") || !local.Remote(c.String("node")) || c.String("scheduler") != "" {
			return errors.New("SPIFFE requires an explicit -node https://IP:port without -scheduler")
		}
		cfg, source, err := identity.Client(c.Context, id, server)
		if err != nil {
			return err
		}
		defer source.Close()
		remoteTr.TLSClientConfig = cfg
	}
	tr := local.NewTransport(remoteTr)
	var baseTransport http.RoundTripper = tr
	if operator {
		baseTransport = authTransport{base: baseTransport, token: operatorToken, trace: c.Bool("trace")}
	} else if tok, admin := os.Getenv("WAS_AUTH_TOKEN"), os.Getenv("WAS_ADMIN_TOKEN"); tok != "" || admin != "" || c.Bool("trace") {
		baseTransport = authTransport{base: baseTransport, token: tok, adminToken: admin, trace: c.Bool("trace")}
	}
	client := &http.Client{
		Transport:     baseTransport,
		Timeout:       12 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	defer client.CloseIdleConnections()
	if cmd == "rollout" {
		return rollout(c, client)
	}
	var host string
	dest := placement{client: client, function: name + pin.Suffix()}
	if c.String("scheduler") != "" {
		var err error
		dest.schedulers, err = parseSchedulers(c.String("scheduler"))
		if err != nil {
			return err
		}
		if cmd != "invoke" && cmd != "bench" && cmd != "call" && cmd != "raw" {
			return fmt.Errorf("-scheduler is only supported for invoke, call, raw, and bench")
		}
	} else {
		var err error
		host, err = route(c.String("nodes"), c.String("node"), name)
		if err != nil {
			return err
		}
	}
	if worker != "" {
		host += "/workers/" + worker
	}
	dest.host = host
	if cmd == "drain" || cmd == "resume" || cmd == "remove-worker" {
		return changeMembership(client, host, cmd, name, out)
	}
	if cmd == "raw" {
		return rawCall(client, &dest, dest.function, os.Stdin, out)
	}
	if cmd == "pipeline" {
		reqBody := map[string]any{"steps": pipeSteps}
		if c.String("abi") == "i32" {
			v, err := strconv.ParseInt(pipeArg, 10, 32)
			if err != nil {
				return err
			}
			reqBody["input"] = v
		} else if v, err := strconv.ParseInt(pipeArg, 10, 32); err == nil && !c.IsSet("abi") {
			reqBody["input"] = v
		} else {
			reqBody["payload"] = pipeArg
		}
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return err
		}
		req, err := http.NewRequest("POST", local.Base(host)+"/pipeline", bytes.NewReader(raw))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		if err != nil {
			return err
		}
		if resp.StatusCode != 200 {
			return fmt.Errorf("%s: %s", resp.Status, bytes.TrimSpace(data))
		}
		_, err = fmt.Fprintln(out, string(bytes.TrimSpace(data)))
		return err
	}
	if cmd == "bench-jobs" {
		return benchmarkJobs(c, client, tr, host, input, workload)
	}
	if cmd == "async" {
		data, err := asyncInvoke(client, host, name, input)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, string(bytes.TrimSpace(data)))
		return err
	}
	if cmd == "job" {
		data, err := getJob(client, host, jobID, c.Int("wait-ms"))
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, string(bytes.TrimSpace(data)))
		return err
	}
	if cmd == "deploy" {
		endpoint := local.Base(host) + "/functions"
		if workload || operator {
			endpoint += "/" + name
		}
		data, err := deployFunc(client, endpoint, wasmPath, deployment{
			Name: name, Class: c.String("class"), Stateful: c.Bool("stateful"),
			CreateOnly: c.Bool("create-only"), IfRevision: c.String("if-revision"),
			SameInterface: c.Bool("require-same-interface"),
			Deadline:      optionalUint(c, "deadline-us"), Fuel: optionalUint(c, "fuel"),
			MaxQueue:    optionalUint(c, "max-queue-us"),
			Concurrency: optionalUint(c, "concurrency"),
		})
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, string(bytes.TrimSpace(data)))
		return err
	}
	if cmd == "revisions" || cmd == "rollback" {
		endpoint := local.Base(host) + "/functions/" + name
		method := http.MethodGet
		if cmd == "rollback" {
			endpoint += "/rollback/" + c.Args().Get(1)
			method = http.MethodPost
		} else {
			endpoint += "/revisions"
		}
		req, err := http.NewRequestWithContext(c.Context, method, endpoint, nil)
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil {
			return err
		}
		if resp.StatusCode != 200 && resp.StatusCode != 201 {
			return fmt.Errorf("%s: %s", resp.Status, bytes.TrimSpace(data))
		}
		_, err = fmt.Fprintln(out, string(bytes.TrimSpace(data)))
		return err
	}
	if cmd == "delete" {
		data, err := deleteFunc(client, host, name)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, string(bytes.TrimSpace(data)))
		return err
	}
	if cmd == "logs" || cmd == "traces" {
		path := "traces"
		if workload {
			path += "/" + name
		}
		data, err := request(client, host, path, "", 0, nil, nil)
		if err != nil {
			return err
		}
		if cmd == "traces" {
			_, err = fmt.Fprintln(out, string(bytes.TrimSpace(data)))
			return err
		}
		var entries []map[string]any
		if err := json.Unmarshal(data, &entries); err != nil {
			return err
		}
		enc := json.NewEncoder(out)
		for _, e := range entries {
			if name != "" && e["function"] != name {
				continue
			}
			if err := enc.Encode(e); err != nil {
				return err
			}
		}
		return nil
	}
	if cmd == "list" || cmd == "describe" {
		data, err := request(client, host, "functions", "", 0, nil, nil)
		if err != nil {
			return err
		}
		if cmd == "describe" {
			var functions []json.RawMessage
			if err := json.Unmarshal(data, &functions); err != nil {
				return err
			}
			for _, raw := range functions {
				var info struct{ Name string }
				if err := json.Unmarshal(raw, &info); err != nil {
					return err
				}
				if info.Name == name {
					return json.NewEncoder(out).Encode(raw)
				}
			}
			return fmt.Errorf("unknown function %q", name)
		}
		_, err = fmt.Fprintln(out, string(bytes.TrimSpace(data)))
		return err
	}
	if cmd == "bench" {
		return benchmark(c, client, tr, &dest)
	}
	var data []byte
	err = dest.invoke(func(endpoint string) error {
		var callErr error
		data, callErr = request(client, endpoint, cmd, dest.function, input, payload, nil)
		return callErr
	})
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, string(bytes.TrimSpace(data)))
	return err
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {

		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
