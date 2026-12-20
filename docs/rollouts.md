# Roll out a module across standalone workers

Use `was rollout` to replace the module of an existing stateless, on-demand function one worker at a time. The first worker is the canary. Each worker keeps its own configuration, including concurrency, class, fuel, deadlines, queue limit, environment and capabilities. The CLI never needs the environment values. For a configuration change or first installation, use [guarded deployment](recovery.md#guard-a-deployment).

Workers need [local storage](recovery.md#enable-storage), compatible declared interfaces, build metadata and the replacement endpoint. Use 1–32 explicit direct addresses in rollout order. Choose private shared memory or `https://IP:port` with [data and administrator credentials](getting-started.md#remote-access). The command does not use a scheduler or SPIFFE proxy. Limit local access to trusted operators. Generate a fresh preview after upgrading from the earlier plan format.

**Choose a safe probe.** Applying the plan really invokes the function once on each worker reached, including workers that already have the desired bytes. Use an input without external effects and an output that stays constant across invocations. The command checks signed 32-bit integers, exact UTF-8 output for declared byte functions or WIT JSON values. Untyped bytes, stateful functions and periodic functions are excluded.

## Try two local workers

Build the examples and prepare two new state directories. Use persistent storage outside the build tree for real services.

```sh
make build
for worker in canary stable; do
  mkdir -m 700 "target/$worker-state"
  jq -n --arg name "$worker" --arg dir "$PWD/target/$worker-state" '{
    node: $name,
    storage: {directory: $dir},
    functions: [{name:"calc", module:"target/increment.wasm", class:"best_effort"}]
  }' > "target/$worker.json"
done
```

Start `target/release/was-node target/canary.json` and `target/release/was-node target/stable.json` in separate terminals. Both start with `calc(6)` returning 7. The candidate squares the input, so its expected result is 36.

## Preview and apply

Preview from the repository root. Save the original plan for recovery.

```sh
workers=shm://canary,shm://stable
target/was -nodes "$workers" -expect 36 rollout calc target/square.wasm 6 > target/plan.json
jq . target/plan.json
```

The preview reads current deployments and revision histories. It checks worker compatibility, module header and probe format without uploading the module or invoking a guest. Review the ordered addresses, module digest, previous revisions and each action. `keep` means the active bytes already match. `replace` will create a new revision. Full candidate compilation and exact interface validation take place on each worker during application.

```sh
plan=$(jq -er .plan_id target/plan.json)
target/was -nodes "$workers" -expect 36 -apply-plan "$plan" \
  rollout calc target/square.wasm 6 > target/result.json
jq . target/result.json
```

The CLI repeats the preview and checks that the plan ID still matches the worker order, active revisions, interface, module and probe. A mismatch stops the command before any write. The plan ID detects a changed plan. Authorization comes from the direct worker connection.

For each replacement the CLI sends `POST /functions/{name}/replace/{revision}` with the base64 module in `wasm_b64`. The worker compares the active UUID, checks the candidate interface and publishes under its deployment lock. The CLI [pins the probe](placement.md#pin-a-build) to the reviewed module and contract. It checks the active revision and artifact digest before and after the probe. Only a matching result within the worker deadline advances the rollout. A successful full report has `status: complete` and all workers marked `verified`.

## Reconcile a release in batches

To pause after the canary, use this sequence **instead of the full apply above**. Keep the original `target/plan.json` and its reviewed ID. The example allows two execution slots in total and changes at most one worker per pass.

```sh
plan=$(jq -er .plan_id target/plan.json)
target/was -nodes "$workers" -expect 36 -max-slots 2 -batch-size 1 \
  -apply-plan "$plan" rollout calc target/square.wasm 6 > target/canary-result.json
jq '{status,workers}' target/canary-result.json
```

A successful batch reports `partial` if another replacement is pending. Inspect the canary. You can now restart the CLI or a durable worker. To preview the remaining work, repeat the original targets, input, expected result and module with `-reconcile`.

```sh
target/was -nodes "$workers" -expect 36 -max-slots 2 \
  -reconcile target/plan.json rollout calc target/square.wasm 6
```

Check the current revisions and actions. To advance, supply the original ID. Repeat this command until the status is `complete`.

```sh
target/was -nodes "$workers" -expect 36 -max-slots 2 -batch-size 1 \
  -reconcile target/plan.json -apply-plan "$plan" rollout calc target/square.wasm 6
```

* `-reconcile` reads an original preview up to 64 KiB. It inspects the supplied workers again. It accepts the original revisions and lets a planned replacement become `keep` when the desired module, contract and slot count are already active. The new UUID can come from another deployer. This checks build identity, without comparing environment or other private configuration. A separate revision with the old bytes still counts as drift. Review a new plan for unrelated changes.
* The reconciliation preview shows current revisions and keeps the original plan ID. Save the original preview separately from subsequent reports. A repeat apply probes matching workers again without creating duplicate revisions. Restoring the original UUID by rollback makes it eligible for replacement again. Stop resuming the old plan if you intend to keep the rollback.
* `-batch-size` limits replacements to 1–32 per apply. Probes of matching workers do not consume the limit. Omit the flag to finish all remaining workers. Check the report status even when the command exits successfully.
* `-max-slots` (1–512) rejects a preview or apply when `total_slots`, the sum of this function's configured concurrency across **all** listed workers, exceeds the limit. The plan binds each worker's slot count. The limit excludes other functions and temporary overlapping generations. Each worker still enforces its [local pool limits](getting-started.md#write-a-function).

## Recover from a halt

A failure during application exits nonzero and writes a `halted` report to stdout. Preflight errors go to stderr and can leave the result file empty. Preserve preview and result files separately.

| Worker status | Operator action |
| --- | --- |
| `pending` | No replacement attempted. Inspect current state before resuming. |
| `rejected` | The worker refused the request. Check the reported error and current interface. |
| `unknown` | The replacement may have committed. Inspect the active UUID and digest before sending another write. |
| `installed` or `unverified` | Inspect the revision and the probe result. A failed check can leave the new revision serving traffic. |
| `verified` | The probe passed and the reviewed artifact was active at the final check. |

Inspect the affected worker directly. The first address in this example is the canary.

```sh
target/was -node shm://canary describe calc
target/was -node shm://canary revisions calc
```

To undo the canary, first confirm the active revision still belongs to this rollout and coordinate with other deployers. Rollback is unconditional. Use the original plan’s worker-specific UUID.

```sh
previous=$(jq -er '.workers[] | select(.address=="shm://canary") | .previous_revision' target/plan.json)
target/was -node shm://canary rollback calc "$previous"
target/was -node shm://canary invoke calc 6
```

A replacement preserves its immediate predecessor within the [history limits](recovery.md#deploy-and-roll-back). Further changes can evict older revisions. After a partial rollout or client crash, inspect uncertain outcomes first. [Reconcile](#reconcile-a-release-in-batches) from the reviewed preview or make a fresh preview if the targets or release have changed.

This is a sequence of live worker updates. During a rollout, name-only calls can reach either version. [Pin the build](placement.md#pin-a-build) for callers that require one version or [drain the worker](placement.md#drain-and-remove-a-worker) before replacing it. The CLI runs on demand. It does not start replicas, weight traffic, coordinate a fleet-wide transaction or roll back automatically. Changes after a worker’s final check require another inspection. Run `make test-rollout` for a disposable two-worker failure and restart exercise.
