# Task Queue — TypeScript

Same design as the Go version: enqueue a job, worker atomically claims
and executes it via `SELECT ... FOR UPDATE SKIP LOCKED`. This has been
typechecked and build-verified already — it should run cleanly.

## Prerequisites

- Node.js 18+
- Docker (for Postgres)

## 1. Start Postgres

```powershell
docker compose up -d
docker compose ps   # wait for "healthy"
```

## 2. Run the migration

```powershell
Get-Content migrations\0001_create_jobs.sql | docker exec -i taskqueue-postgres psql -U taskqueue -d taskqueue
```

## 3. Install dependencies

```powershell
npm install
```

## 4. Typecheck (sanity check before running)

```powershell
npm run typecheck
```

Should produce no output — that means no type errors.

## 5. Enqueue a test job

`npm run enqueue -- ...` unreliably passes flags through on some npm
versions (they get eaten before reaching `ts-node`). Call `ts-node`
directly via `npx` instead:

```powershell
npx ts-node src/cli.ts --type=email.send --payload='{"to":"test@example.com"}' --priority=2
```

(PowerShell quoting note: if the inline JSON gives you trouble, start
with `npx ts-node src/cli.ts --type=email.send` to confirm the plumbing
works, then come back to a real payload.)

## 6. Run the worker

```powershell
npx ts-node src/worker.ts
```

Should immediately log claiming and completing the job, then sit
polling silently. Ctrl+C to stop.

## 7. Verify in the DB directly

```powershell
docker exec -it taskqueue-postgres psql -U taskqueue -d taskqueue -c "SELECT id, job_type, status, attempts FROM jobs;"
```

Status should show `succeeded`.

## What's different from the Go version (conceptually — nothing you need to do)

- `pg`'s `Pool` plays the same role as Go's `pgxpool.Pool` — a
  connection pool the store pulls connections from.
- `claim()` and `fail()` check out a dedicated `client` from the pool
  for their transactions (`BEGIN`/`COMMIT`/`ROLLBACK` as explicit
  queries) — same reason as Go's `tx.Begin()`: a transaction needs the
  *same* underlying connection across multiple statements.
- The `finally { client.release() }` block is doing the same job as
  Go's `defer tx.Rollback()` — guaranteed cleanup no matter which path
  through the function you took.
- To run multiple workers in parallel (Phase 2), just run
  `npm run worker` in several terminals — each is a separate Node
  process, which is how you get real parallelism here, same as running
  multiple Go worker binaries.

## Next: try before moving to Phase 2

- Enqueue a few jobs with different `--priority` values, confirm higher
  priority gets claimed first
- Enqueue with the same idempotency key twice (small CLI addition
  needed — ask if you want it wired up) and confirm only one row exists
- Open `src/store/postgresStore.ts` and read `claim()` — same logic as
  the Go version, just as async/await instead of Go's explicit
  err-checking

## Phase 2 — concurrency stress test

Proves multiple workers running at the same time never claim the same
job. Run the migration first if you haven't:

```powershell
Get-Content migrations\0002_processed_by_log.sql | docker exec -i taskqueue-postgres psql -U taskqueue -d taskqueue
```

Then:

```powershell
# 1. Seed 50 jobs
npx ts-node src/test/seed.ts 50

# 2. Spawn 5 real worker processes, let them race for the jobs,
#    wait for the queue to drain, then stop them
npx ts-node src/test/spawnWorkers.ts 5

# 3. Check the results
npx ts-node src/test/checkDoubleClaims.ts
```

Expect `✅ PASS` — 50 log entries, 50 succeeded jobs, 0 double-claims.

Try cranking up the numbers (`seed.ts 500`, `spawnWorkers.ts 20`) to
put more pressure on it. If you ever see a `❌ FAIL`, that's a genuine
bug worth digging into — paste the output and we'll debug from there.


## Phase 2.5: HTTP API + dashboard

```powershell
Get-Content migrations\0003_cancelled_status.sql | docker exec -i taskqueue-postgres psql -U taskqueue -d taskqueue

npx ts-node src/api/server.ts          # API on :3001
cd frontend; npm install; npm run dev  # dashboard on :5173
```

| Method | Path | Notes |
|---|---|---|
| GET | `/api/health` | |
| GET | `/api/stats` | count per status (zeros included) |
| GET | `/api/jobs?status=&limit=&offset=` | newest first, `limit` 1–200 (default 50) |
| GET | `/api/jobs/:id` | 400 for non-UUID, 404 if missing |
| POST | `/api/jobs` | `{ jobType, payload?, priority?, maxAttempts?, idempotencyKey?, runAt? }` → 201 |
| POST | `/api/jobs/:id/cancel` | pending → cancelled; 409 otherwise |
| POST | `/api/jobs/:id/retry` | dead_letter → pending, attempts reset; 409 otherwise |

Prove it (run with no workers running):

```powershell
npx ts-node src/test/apiSmoke.ts
```

### "password authentication failed for user taskqueue"

If a native Windows Postgres service is installed, it also listens on
5432 and answers `localhost` instead of the container. Either stop that
service, or move the container:

```powershell
$env:POSTGRES_PORT = 5433; docker compose up -d
$env:DATABASE_URL = "postgres://taskqueue:taskqueue@localhost:5433/taskqueue"
```

## Phase 3: reaper, leases, heartbeats

```powershell
npx ts-node src/reaper.ts                                   # alongside your workers
$env:LEASE_DURATION_MS = 10000; npx ts-node src/worker.ts   # lease is configurable
```

Prove it (no other workers/reapers running, empty queue):

```powershell
npx ts-node src/test/faultTolerance.ts
```

Scenario A kills a worker with SIGKILL mid-job, checks the job stays
stuck with no reaper (control), then starts the reaper and checks a
fresh worker finishes it with `attempts = 2`. Scenario B runs a job for
3.5x its lease and checks heartbeats keep it at `attempts = 1`.

## Phase 4: retries, terminal errors, poison jobs

Handlers live in `src/handlers/` and are looked up by `jobType`. A
handler throws `TerminalError` when retrying can't help; anything else it
throws is retried with exponential backoff (4s, 8s, 16s, ... + jitter)
until `max_attempts`, then dead-lettered. A job type with no handler is
dead-lettered on its first attempt.

A job that crashes every worker that runs it (a "poison job") is
dead-lettered by the reaper once its final attempt's lease expires,
instead of taking workers down forever.

Prove it (no other workers or reapers running, empty queue; takes ~40s):

```powershell
npx ts-node src/test/retryPolicy.ts
```

## Phase 5: idempotency (effects ledger)

```powershell
Get-Content migrations\0004_job_effects.sql | docker exec -i taskqueue-postgres psql -U taskqueue -d taskqueue
Get-Content migrations\0005_demo_accounts.sql | docker exec -i taskqueue-postgres psql -U taskqueue -d taskqueue
```

Delivery stays at-least-once; effects become exactly-once. A handler
wraps each side effect in `ctx.once`:

```ts
await ctx.once("credit", async (tx) => {
  await tx.query(`UPDATE accounts SET balance = balance + $1 WHERE id = $2`, [amount, account]);
  return { credited: amount };
});
```

The ledger row `(job_id, "credit")` and the effect commit in one
transaction, so a re-delivered job (worker crash, lost lease, DLQ
replay) skips it and gets the stored result back. The name must be
stable across deliveries. For external APIs, send `ctx.effectKey("charge")`
as the downstream idempotency key.

Prove it (no other workers or reapers running, empty queue):

```powershell
npx ts-node src/test/idempotency.ts
```

It kills a worker after the credit commits but before `complete()`, and
checks the account is credited once; a control handler with a
per-attempt key must double-credit.

## Phase 6: delayed and cron jobs

```powershell
Get-Content migrations\0006_schedules.sql | docker exec -i taskqueue-postgres psql -U taskqueue -d taskqueue
npx ts-node src/scheduler.ts   # alongside worker(s) and reaper
```

Delayed job (delay measured on the database clock):

```powershell
Invoke-RestMethod -Method Post http://localhost:3001/api/jobs -ContentType application/json -Body '{"jobType":"email.send","payload":{},"delayMs":60000}'
```

Cron schedule (5 fields, or 6 with leading seconds; IANA timezone):

```powershell
Invoke-RestMethod -Method Put http://localhost:3001/api/schedules/nightly-report -ContentType application/json -Body '{"cronExpr":"0 2 * * *","timezone":"Asia/Kolkata","jobType":"example.job"}'
```

`PATCH /api/schedules/:name {"enabled":false}` pauses, `DELETE` removes.
The dashboard has a delay field on the enqueue form and a schedules panel.

Each due slot becomes one ordinary job (`run_at` = the slot, idempotency
key `schedule:<id>:<slot>`), so it gets retries, leases and the effects
ledger like any other job. If the scheduler was down, missed slots are
coalesced into a single job.

Prove it (no other workers, reapers or schedulers running, empty queue; ~25s):

```powershell
npx ts-node src/test/scheduling.ts
```

## Phase 7: history, metrics, dead-letter replay

```powershell
Get-Content migrations\0007_job_events.sql | docker exec -i taskqueue-postgres psql -U taskqueue -d taskqueue
```

Every job state transition is recorded in `job_events` by a database
trigger, in the same transaction as the transition itself. Nothing in the
application has to remember to log it, and a job's history always ends at
its current status. The reaper marks its transitions as `lease_expired`,
so a crashed worker is distinguishable from a failing handler.

```powershell
Invoke-RestMethod http://localhost:3001/api/jobs/<id>/events      # one job's history
Invoke-RestMethod http://localhost:3001/api/metrics?window=300     # JSON snapshot
Invoke-RestMethod http://localhost:3001/metrics                    # Prometheus text format
Invoke-RestMethod -Method Post http://localhost:3001/api/dead-letter/replay -ContentType application/json -Body '{"jobType":"email.send","limit":100}'
```

Metrics are computed from the database at request time: job counts by
status, transition counters, queue lag (age of the oldest due-but-unclaimed
job), run-time p50/p95/p99 and rates over the window, and dead letters by
type. Any API replica reports the same numbers.

The dashboard shows a metrics strip, a dead-letter panel with per-type and
"replay all" buttons, and a history timeline when you expand a job.

Prove it (no other workers, reapers or schedulers running, empty queue; ~30s):

```powershell
npx ts-node src/test/observability.ts
```

## Phase 8: partitioning by key, load test

```powershell
Get-Content migrations\0008_partition_keys.sql | docker exec -i taskqueue-postgres psql -U taskqueue -d taskqueue
Get-Content migrations\0009_partition_probe_index.sql | docker exec -i taskqueue-postgres psql -U taskqueue -d taskqueue
```

Jobs that share a `partitionKey` run **one at a time, in the order their
enqueue committed**. Jobs without a key are unaffected and run in parallel
as before.

```powershell
npx ts-node src/cli.ts --type=email.send --partition-key=account:42
Invoke-RestMethod -Method Post http://localhost:3001/api/jobs -ContentType application/json -Body '{"jobType":"email.send","partitionKey":"account:42"}'
```

The dashboard's enqueue form has a partition key field, and the jobs table shows each job's key and sequence number.

- A failing head job blocks its key through its retry backoff, so job N+1
  never overtakes job N. The key unblocks when the head succeeds,
  dead-letters or is cancelled. A crash-looping head is dead-lettered by the
  reaper (Phase 4), so it can't block its key forever.
- Priority orders heads *across* keys; it never lets a job jump its own key.

How it's enforced:

| Piece | Job |
|---|---|
| claim rule | a keyed job is eligible only if nothing in its key is `claimed` and nothing older in its key is unfinished |
| `uq_jobs_one_claimed_per_partition` | partial unique index: the database refuses a 2nd claimed job per key, so races in the rule above (e.g. a DLQ replay committing an old job mid-claim) can't break it. `claim()` treats the resulting 23505 as a lost race and retries |
| per-key advisory lock at enqueue | held until commit, so `partition_seq` order = commit order. Without it, a slow enqueue could take a lower seq, commit late, and jump ahead of a job that was already visible |

Prove it (no other workers, reapers or schedulers running, empty queue; ~30s):

```powershell
npx ts-node src/test/partitioning.ts
```

Part A covers each rule step by step and builds both races deterministically
with a held-open transaction. Part B runs 4 workers and a reaper over 8
contended keys, a head that fails once and a head that crashes its worker
twice. It checks ordering from the history table and, independently, with a
probe handler that holds an advisory lock per key while it runs.

Load test (real workers, no-op handler, each scenario from a vacuumed table with
statistics gathered while idle):

```powershell
npx ts-node src/test/loadTest.ts 8 2000   # workers, jobs per group
```

Measured with 8 workers on Docker Desktop (Windows). Absolute numbers vary between runs on this machine; the ratios are stable:

| Scenario | jobs/s |
|---|---|
| unkeyed | ~455 |
| 200 keys x 10 | ~455 |
| 4 keys x 500 (at most 4 in flight) | ~235–260 |
| one key with a 2000-job backlog at higher priority, in front of 2000 unkeyed jobs | ~217 |

The load test found a real bug. Keyed claims were up to 50x slower after
`ANALYZE` had run on an idle queue: the planner believed nothing was
pending and answered the "older job in my key?" probe by walking every
pending job. Migration 0009 rewrites the probe so that bad plan is not
possible at all (details in the file).

The last row is the known limit of this design. Every claim walks past the hot key's blocked
rows (about 1ms per 2,000) before reaching other work. A per-key "head" table would remove that
walk, at the cost of more writes on every transition; it isn't built.
