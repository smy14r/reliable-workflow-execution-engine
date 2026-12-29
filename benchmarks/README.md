# Bounded local benchmark
Requires Node 22+, local Unix-socket Docker/Compose v2, and the verified reliability core. No npm dependencies. Run from the repository root:
```sh
node --check scripts/benchmark.mjs
node --test scripts/benchmark.test.mjs
node --experimental-test-coverage --test scripts/benchmark.test.mjs
# Verify the source before building benchmark images:
mvn verify
node scripts/benchmark.mjs --pilot --output benchmarks/pilot.json
node scripts/benchmark.mjs --reuse-images --output benchmarks/benchmark.json
```
Default builds the shared `workflow-benchmark-local:latest` API/worker image; `--reuse-images` requires that tag from a prior local build. The selected image ID is recorded. Each invocation uses a UUID Compose project/private database volume, publishing automatic loopback ports with `WORKFLOW_DB_PORT=0`, `WORKFLOW_API_PORT=0`, `WORKFLOW_WORKER_PORT=0`. Only its own project/volumes are removed in `finally`; images remain. A stdin-only image override leaves Compose unchanged. Commands, HTTP and polling are bounded: 30-minute run deadline, then up to 60 seconds cleanup. Failures save partial JSON and exit nonzero. Forcibly terminating Node bypasses `finally`.

Workers 1, 2, 4 run sequentially: one warmup, then 6 pilot or 30 full workflows each. Seven-task DAG: 50ms root → four parallel 50ms branches → sum join (1+2+3) → 50ms tail. Default one-attempt policies remain unchanged. Completion = final attempt finish − workflow creation; execution = attempt finish − start; queue wait = **attempt start − workflow creation**, including dependency waits/retries, not scheduler-ready latency. Median/nearest-rank p95 include sample counts. Throughput includes submission/poll overhead; 200ms polling introduces observation error. Raw workflows/attempts, API/worker metrics, Docker CPU/memory snapshots, exposed DB pool metrics, hardware/OS/Node/Docker versions are retained.

`--targets "$TARGETS_JSON"` accepts JSON mapping measured dotted paths (e.g. `runs.0.completion.p95Millis`, `recovery.recoveryMillis`) to numeric `{min,max}` bounds. Invalid fields/bounds and failed thresholds exit nonzero. Targets below were recorded from a real pilot before the final run; simulated orchestration tests write no benchmark results and do not establish engine correctness.

## Runtime contracts
- API `state`, `createdAt`, task results, `/workflows/{id}/attempts`, and optional execution policy; allowlisted `delay`/`db_write` with durable recovery.
- Worker `/metrics` on externally listening container port 9091, published `127.0.0.1:${WORKFLOW_WORKER_PORT:-0}:9091`; API `/health/ready`, `/actuator/prometheus`, container port8080; PostgreSQL5432.
- Durable global gauge **`workflow_effects`**, immediately reflecting committed unique DB effects. Override with `--effect-metric NAME`; pool metrics are optional and marked absent if unexposed.

Recovery scales to one worker, submits `db_write {value:7,afterEffectMillis:3000}` with `{maxAttempts:3,timeoutMillis:30000,retryDelayMillis:100}`, waits for one committed effect while running, validates the exact worker's project/service labels, kills only that ID, restarts it, and requires successful retry with exactly one effect. Fixed 5s lease/500ms heartbeat/polling fit the bounded 120s recovery window. Recovery time starts at the kill command. Extra attempts and duplicate effects are recorded separately, including effect violations in partial results.

## Measured local results
`pilot.json` contains six workflows per worker count; `targets.json` was recorded before `local-results.json`, which contains thirty per count. Both used the freshly built frozen-core image `sha256:3544fa43312703d9f5db31b38997eda5b0b0a86efb29f5ca1e56d452d0dffd36`. This checkout includes the successful pilot and final measured reports.

The runner omits machine hostnames from reports; measured values are unchanged.
A new pilot does not automatically regenerate `targets.json`. For new hardware or workloads,
record new target bounds and their derivation before the final run rather than treating the
stored local targets as universal performance requirements.

| Workers | Pilot workflows/s | Final workflows/s | Completion median / p95 (ms) | Queue wait median / p95 (ms) | Execution median / p95 (ms) |
| --- | --- | --- | --- | --- | --- |
| 1 | 0.452 | 0.490 | 31792 / 58988 | 30590 / 57877 | 289.5 / 317 |
| 2 | 0.803 | 0.879 | 18136 / 32955 | 17055.5 / 31874 | 315 / 376 |
| 4 | 0.893 | 1.235 | 13420.5 / 23176 | 12064.5 / 22139 | 431 / 530 |

All 22 checks passed: throughput floors 0.316/0.561/0.625 workflows/s (70% of pilot); completion p95 ceilings 98915/55348/49940ms (5x batch ratio, 50% headroom, 500ms allowance); recovery ceiling 13646ms (1.5x pilot recovery, capped at 15s); zero duplicate effects, zero extra workload attempts, and active workflows throughout the load snapshot. Full thresholds/methods are in `targets.json`.

Final recovery took 9045.692ms; attempt 1 failed with `lease_expired`, attempt 2 succeeded. `workflow_effects` was **0 before / 1 at kill / 1 afterward**, so delta=1, duplicate attempts=1, duplicate effects=0. Pilot recovery took 9096.772ms. Cleanup succeeded for both projects.

Under-load worker CPU sums for 1/2/4 were **273.98% / 506.05% / 676.23%** (100%=one core), and worker memory sums **365.8 / 746.7 / 1328.3MiB**. All 30 workflows were active at snapshot start and end; API/DB resource samples and exposed DB pool metrics are also retained.

Host: Apple M4 Max, 16 logical CPUs, 48GiB RAM, Darwin arm64, Node24.1.0; Docker Desktop allocated 8 CPUs and approximately 14.37GiB. These are single local synthetic runs, not production SLOs or linear-scaling claims. Child JVM startup, finite batches, 200ms status polling and snapshot overhead affect results; CPU/memory values are snapshots, not averages or peaks.

Exact final command (after recording targets):
```sh
node scripts/benchmark.mjs --reuse-images --targets "$(node -p 'JSON.stringify(require("./benchmarks/targets.json").thresholds)')" --output benchmarks/local-results.json
```
