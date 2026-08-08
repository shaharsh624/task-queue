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
  _same_ underlying connection across multiple statements.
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
