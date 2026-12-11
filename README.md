# Task Queue — TypeScript

Same design as the Go version: enqueue a job, worker atomically claims
and executes it via `SELECT ... FOR UPDATE SKIP LOCKED`. This has been
typechecked and build-verified already — it should run cleanly.

## Prerequisites

- Node.js 18+
- Docker (for Postgres)

## 0. Local settings (`.env`)

```powershell
Copy-Item .env.example .env   # then edit: e.g. POSTGRES_PORT=5433 and the matching DATABASE_URL
```

`docker compose` and the npm scripts (`npm run api`, `worker`, `reaper`,
`scheduler`, `migrate`, `keys`, `enqueue`, and `npm run ts <file>` for tests)
read it. In PowerShell, pass flags through npm with a quoted `'--'`:
`npm run keys '--' create --name=me --role=admin`.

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

## Phase 9: job types as data (HTTP, email, script, SQL, fanout)

```powershell
Get-Content migrations\0010_job_results.sql | docker exec -i taskqueue-postgres psql -U taskqueue -d taskqueue
Get-Content migrations\0011_job_types.sql | docker exec -i taskqueue-postgres psql -U taskqueue -d taskqueue
docker compose up -d   # now also starts Mailpit: SMTP on 1025, inbox UI at http://localhost:8025
```

A **job type** is a row in `job_types`: a name, a **kind**, a kind-specific
`config`, and defaults (priority, max attempts, timeout). Every kind except
`code` runs a built-in executor, so a new type needs **no code change**:
create it in the dashboard's *Job types* panel (or `PUT /api/job-types/<name>`),
then enqueue jobs of it.

| Kind | What one job does | Result stored on the job | Duplicates under redelivery |
|---|---|---|---|
| `http` | one request (method, URL, headers, query, body) | status, key headers, body (parsed JSON), capped at 64 KB | same `Idempotency-Key: <jobId>:http` on every delivery; the downstream dedupes |
| `email` | one message over SMTP (`SMTP_URL`) | message id, accepted/rejected | sent inside the effects ledger: concurrent or later deliveries don't resend; a crash in the milliseconds between "accepted" and "ledger committed" can |
| `script` | runs a file from `scripts/` (payload on stdin, no shell) | exit code, stdout (parsed if JSON), stderr, capped | the script gets `TQ_EFFECT_KEY` to pass downstream; scripts must be idempotent |
| `sql` | runs a saved query from `queries/` with bound parameters | rows (up to `maxRows`), row count | on the `queue` connection the query and the ledger commit together: **exactly once**. Other connections (`TQ_SQL_<NAME>`) are at-least-once, optionally read-only |
| `fanout` | creates one child job per item | child count and ids | children are inserted inside the ledger, each with key `<parentId>:fanout:<i>`: one set of children, ever |
| `code` | a handler registered in `src/handlers` | whatever the handler returns | as the handler implements it |

Config values are templates filled from the job:
`{{payload.to}}`, `{{job.id}}`, `{{secret.SLACK}}` (reads the worker's
`TQ_SECRET_SLACK`, and only `TQ_SECRET_*` variables), and `{{item}}`/`{{index}}`
in a fanout's child template. A value that is exactly one placeholder keeps its
type (`"{{payload.items}}"` stays a list). Filters: `| url`, `| json`. It's
substitution only, never evaluation.

```powershell
# A Slack notifier, then a job for it
Invoke-RestMethod -Method Put http://localhost:3001/api/job-types/slack.notify -ContentType application/json `
  -Body '{"kind":"http","config":{"url":"{{secret.SLACK_WEBHOOK_URL}}","body":{"text":"{{payload.text}}"}},"defaultMaxAttempts":3}'
Invoke-RestMethod -Method Post http://localhost:3001/api/jobs -ContentType application/json `
  -Body '{"jobType":"slack.notify","payload":{"text":"deploy finished"}}'
```

Rules that apply to every kind:

- **Retry or give up.** Network errors, timeouts, HTTP 408/429/5xx, SMTP 4xx,
  non-zero script exits and transient SQL errors (connection, deadlock,
  serialization) are retried with the usual backoff. HTTP 4xx, SMTP 5xx, script
  exit 64, SQL syntax/constraint/read-only errors, a missing payload field or
  secret, and an invalid config are terminal: dead-lettered at once.
- **Timeout.** `timeoutMs` bounds one run. The worker aborts it (fetch is
  cancelled, the script's whole process tree is killed, the query is cancelled
  by `statement_timeout`) and records a retryable "timed out".
- **Pause.** A paused type's jobs stay pending; workers skip them. A paused job
  that heads its partition still holds the key.
- **Edits apply to jobs that haven't run yet.** A job reads its type when it
  runs (workers cache types for `JOB_TYPE_CACHE_MS`, 5s).
- **The API only accepts known types.** `POST /api/jobs` and schedules refuse a
  type with no row. A handler that lives in code gets a `code` row (the demo
  handlers are seeded by migration 0011). A registered code handler always wins
  over a row of the same name.

Safety model (as of Phase 9; Phase 10 below adds API keys and a destination
policy for `http`): anyone who can edit a job type can make workers send
requests and email. So a type can never *supply code*: a
script or query is chosen by file name from `scripts/` or `queries/` (bare
names only, checked again on the worker, symlinks resolved), payload values are
passed as arguments or bound parameters and never parsed as shell or SQL, and
scripts don't inherit the worker's secrets or `DATABASE_URL`. Adding a script
or query is a code change.

Prove it (no other workers, empty queue, Mailpit running; ~70s):

```powershell
npx ts-node src/test/jobTypes.ts
```

57 checks across all kinds. The interesting ones: a worker killed mid-request
makes the HTTP call go out twice with the **same** idempotency key; 10
concurrent deliveries of one email job send one message (checked in Mailpit's
API); 10 concurrent deliveries of one SQL job credit an account once; 2
concurrent deliveries of a fanout create one set of children; a timed-out
script's grandchild process is gone too; `../escape.js` is refused even when
the row bypasses the API.

Each guarantee was checked by breaking it on purpose and re-running the test:

| Mutation | Caught by |
|---|---|
| Idempotency-Key per attempt instead of per job | the duplicate-delivery check (keys `…:http-1`, `…:http-2`) |
| HTTP 4xx treated as retryable | the 404 check (job retried instead of dead-lettered) |
| on timeout, kill only the script, not its tree | the grandchild check |
| script name rule weakened | only the save-time check: the worker's folder check still refuses the file (two independent layers) |
| name rule weakened **and** folder check removed | `../escape.js` runs: the escape check |
| email / sql effect name made unique per run | the 10-concurrent-deliveries checks (10 emails, 10 credits) |
| fanout effect name made unique per run | children still 4 (the per-child keys hold); only the "one replayed" check notices |
| ...and the per-child keys too | 8 children for one parent |
| paused filter removed from `claim()` | the paused-type and held-key checks |

## Phase 10: API keys, SSRF guard, Retry-After, deployment

```powershell
npx ts-node src/migrate.ts --baseline=0011   # once, on a database set up by hand (marks 0001-0011 as applied)
npx ts-node src/migrate.ts                   # applies 0012 (and any later migration)
npx ts-node src/keys.ts create --name=me --role=admin
```

`create` prints the key once (`tq_...`); only its SHA-256 is stored. Every
route except `/api/health` now needs `Authorization: Bearer <key>`, including
`/metrics` (Prometheus supports bearer tokens). The dashboard asks for the key
on first load and keeps it in the browser's local storage.

| Role | Can |
|---|---|
| `viewer` | read everything: jobs, history, metrics, job types, schedules |
| `operator` | + enqueue, cancel, retry, replay dead letters, pause/resume types and schedules |
| `admin` | + create/edit/delete job types and schedules, manage API keys |

Editing a job type is admin-only because it decides what the workers send and
run. Keys are managed in the dashboard's *API keys* panel (admins), with
`src/keys.ts list|revoke`, or `GET/POST /api/keys` and
`POST /api/keys/:id/revoke`. Revoking takes effect on the next request (no
cache), and the dashboard drops back to the sign-in screen. Every state-changing
request is logged with the key that made it (`audit: alice (admin) PUT ...`).

```powershell
$h = @{ Authorization = "Bearer $env:TQ_KEY" }
Invoke-RestMethod http://localhost:3001/api/whoami -Headers $h
Invoke-RestMethod -Method Post http://localhost:3001/api/jobs -Headers $h -ContentType application/json -Body '{"jobType":"example.job"}'
```

(The API examples in earlier sections need the same `-Headers $h` now.)

**Where `http` job types may connect.** Anyone who can edit a type, or put a
URL in a templated payload, could otherwise aim the worker at what only the
worker can reach: the cloud metadata service (`169.254.169.254`, which hands out
credentials), Postgres, Mailpit's API (every captured email), localhost admin
ports. So by default the worker refuses private, loopback, link-local and other
non-public addresses, in every spelling (`2130706433`, `0x7f.1`,
`[::ffff:127.0.0.1]`, NAT64), and:

- `HTTP_ALLOWED_HOSTS=api.example.com,*.hooks.example.com` restricts requests to
  those hosts (unset = any public host).
- A private address is allowed only if its host is listed **exactly**
  (`HTTP_ALLOWED_HOSTS=127.0.0.1,billing.internal`). A wildcard never unlocks one.
- The check runs on the address the socket actually connects to (a resolver
  installed on the connection), so a name that resolves to `127.0.0.1`, or that
  changes its answer between check and connect (DNS rebinding), is refused.
- Redirects are followed by hand (max 5), each hop checked again. A hop to
  another origin drops the headers from the type's config (except `Content-Type`,
  `Accept` and the idempotency key), so a secret meant for the first host doesn't
  travel. `followRedirects: false` turns this off.
- A literal destination is refused when the type is saved, too (400); a
  templated host is checked when the job runs.

**Retry-After and per-type retry policy.** A 429 or 503 with `Retry-After`
(seconds or an HTTP date) is retried no sooner than that (capped at 1 hour);
code handlers can throw `RetryAfterError` for the same effect. A type can set
`retryBaseMs` and `retryMaxMs`: retry N waits `base x 2^N`, capped, plus up to
20% jitter (defaults 2s and 5 min). A Retry-After never buys an extra attempt.

**Deployment.** One image runs every process; the API also serves the built
dashboard, so it's one origin and no CORS:

```powershell
docker compose --profile app up -d --build                # migrate, API + dashboard on :8080, 2 workers, reaper, scheduler
docker compose run --rm api node dist/keys.js create --name=me --role=admin
```

`docker compose up -d` without the profile still starts only Postgres and
Mailpit, for running from source. Migrations run once in their own container
(`src/migrate.ts`: each file in a transaction with its bookkeeping row, an
advisory lock against concurrent runs) before anything else starts.

Prove it:

```powershell
npx ts-node src/test/auth.ts        # in-process API, any time
npx ts-node src/test/hardening.ts   # no other workers, empty queue; ~40s
```

`auth.ts` (19 checks) reads the app's real route table and requires it to equal
the test's list of routes and roles, so an endpoint added without deciding who
may call it fails the test. Then it calls every route as 7 callers (no key,
malformed, unknown, revoked admin, viewer, operator, admin): 182 cells, each
401, 403 or past auth as specified. Plus: only hashes in the database, the key
shown once, revocation immediate, no key via query string or Basic auth, the
dashboard public but the API behind it not, security headers, CORS.

`hardening.ts` (43 checks): 34 addresses classified, 11 spellings of loopback
refused, allowlist and wildcard rules, save-time refusal; then real requests:
this machine's hostname and `127.0.0.1.nip.io` (public names, private answers)
refused at connect time with no request reaching the server, every kind of
redirect hop, the secret header staying with the first host, redirect loops,
Retry-After parsing; `fail()` with per-type base/cap and Retry-After; and through
a real worker, a 429 with `Retry-After: 8` rescheduled exactly 8000 ms out.
In the compose stack, `http://mailpit:8025/api/v1/messages`,
`http://postgres:5432/` and the metadata URL all dead-letter on the first attempt.

Each guard was checked by breaking it on purpose and re-running the test:

| Mutation | Caught by |
|---|---|
| `requireRole` lets every key through | the matrix (a viewer's `POST /api/jobs` gets 400 instead of 403) |
| authentication mounted on `/api` only | the matrix and the dashboard check: anonymous `GET /metrics` reaches the route |
| revoked keys still authenticate | the matrix, the revoke-via-API check, and `last_used_at` moving on a revoked key |
| no resolver on the connection (check URL text only) | `127.0.0.1.nip.io` reaches the mock server; this machine's hostname is no longer refused |
| redirect hops not re-checked | the redirect to `169.254.169.254` (an IP literal: no DNS, so only the hop check stops it). A redirect to `localhost` is still refused by the resolver layer: two independent layers |
| headers kept across origins | the cross-origin check: the secret `Authorization` arrives at the second host |
| IPv4-in-IPv6 judged as IPv6 | the classification check (`64:ff9b::7f00:1`, `::127.0.0.1` pass as public) |
| a wildcard unlocks private addresses | the wildcard checks (`*.localhost`, `*.nip.io`) |
| `fail()` ignores Retry-After | the floor and cap checks, and the worker run (4.3s instead of 8s) |
| `fail()` ignores the per-type policy | the base and cap checks (4.5s instead of 200ms) |
