# better-graphile-worker

Typed Graphile Worker queues with Zod schemas, cron and cron-init, durable step checkpoints, waiting on child jobs, job progress, and optional OpenTelemetry. You own the PostgreSQL pool.

## Install

```sh
bun add better-graphile-worker graphile-worker pg zod
```

ESM, Node 20+, TypeScript 5.7+, Graphile Worker 0.17.3–0.17.x, pg 8.16+ (8.x) and Zod 4.x. CI exercises Node 20/22/24/26, minimum/latest peers, NodeNext and bundler resolution. `@opentelemetry/api@^1.9` is optional; tracing is a no-op when absent. The minimum pg version is exercised against native Node and PostgreSQL.

## Define queues and handlers together

Keep each schema, its options and its handler in one `defineQueue` call. Payloads infer from schema output; enqueue inputs infer from schema input. No handler registry or type annotations are required.

```ts
import pg from 'pg'
import { defineQueue, defineQueues, createBetterWorker } from 'better-graphile-worker'
import { z } from 'zod'

const countCharacters = defineQueue({
  name: 'countCharacters',
  inputSchema: z.string().transform(value => value.length),
  processFn: (length, ctx) => {
    ctx.logger.info('counted', { length }) // length: number
  }
})

const sendEmail = defineQueue({
  name: 'sendEmail',
  inputSchema: z.object({ to: z.string().email() }),
  maxAttempts: 5,
  processFn: async (payload, ctx) => {
    ctx.logger.info('sending', { to: payload.to })
    await ctx.createJob(countCharacters, payload.to)
    // The target queue reference checks producer input: string, not number.
  }
})

const dailySweep = defineQueue({
  name: 'dailySweep',
  cron: '0 3 * * *',
  serial: true,
  processFn: (_payload, ctx) => {
    ctx.logger.info('sweeping') // payload: undefined
  }
})

const syncOrders = defineQueue({
  name: 'syncOrders',
  cron: '0 * * * *',
  inputSchema: z.object({ orderId: z.string() }),
  initFn: () => [{ orderId: '1' }] as const,
  processFn: (payload, ctx) => {
    ctx.logger.info('syncing', { orderId: payload.orderId })
  }
})

const queues = defineQueues([sendEmail, countCharacters, dailySweep, syncOrders])
const pgPool = new pg.Pool({ connectionString: process.env.DATABASE_URL })
const worker = createBetterWorker({ pgPool, queues })

await worker.migrate()
await worker.jobs.sendEmail({ to: 'person@example.com' })
await worker.createJobs('countCharacters', ['hello', 'world'] as const)
await worker.start()
```

Inside inline handlers, `ctx.createJob(queue, input)` and `ctx.createJobs(queue, inputs)` take queue definitions. This checks payloads without circular registry inference, including mutually referring queues. Pass the same definition object that was registered; an unregistered reference is rejected before enqueue. Worker/client methods continue to use typed names, such as `worker.createJob('sendEmail', input)`. If a reference can select several queues, its input type must fit every possible target; narrow the reference by `name` when payload types differ.

`defineQueues` preserves the tuple and checks literal names for duplicates, empty names, reserved `then`, and collisions with generated cron-init tasks. Dynamic names and arrays are validated at runtime too. Process handlers and initializers can be synchronous or asynchronous; initializer results can be readonly arrays. Definitions expose readonly names, schemas, options and handlers. Create a new definition when changing configuration.

### Shared producer contracts

When an API server needs definitions without importing worker implementations, omit handlers in a shared module and supply them when constructing the worker. This is optional; use one registration style per worker.

```ts
// contracts.ts
export const queues = defineQueues([
  defineQueue({ name: 'sendEmail', inputSchema: z.object({ to: z.string() }) }),
  defineQueue({ name: 'countCharacters', inputSchema: z.string().transform(value => value.length) })
])

// worker.ts
const worker = createBetterWorker({
  pgPool,
  queues,
  handlers: {
    sendEmail: async (payload, ctx) => {
      await ctx.createJob('countCharacters', payload.to)
    },
    countCharacters: (length, ctx) => {
      ctx.logger.info('counted', { length })
    }
  }
})

// api.ts
import { createJobClient } from 'better-graphile-worker/client'
import { queues } from './contracts.js'

const producer = createJobClient({ pgPool, queues })
await producer.jobs.countCharacters('hello')
await producer.release()
```

Separate handlers infer context enqueue methods from the complete registry and use queue names. Use `satisfies QueueHandlers<typeof queues>` for a reusable handler registry. Handler-free contracts require a handler registry on workers and harnesses. Inline definitions cannot also supply a registry.

Migrate separately using a database owner before starting producers. Ordinary enqueue uses Graphile's public SQL functions and performs no migration checks. An enqueue-only role still needs Graphile's required table, sequence and row-level-security permissions, but does not need schema creation permission. `migrate()`, worker startup and the advanced `getWorkerUtils()` initialize Graphile and can run migrations. `migrate()` also creates this library's tables in the Graphile schema (`bgw_idempotency_keys`, `bgw_worker_heartbeats`, `bgw_job_outcomes`, `bgw_wait_groups` and `bgw_waits`); `start()` and `runOnce()` create them when they are missing. Concurrent utility requests share one initialization. Release/stop never close your pool.

A process that enqueues without starting a worker (an API-only process, a script, a test file) fails on a fresh database until something migrates. `autoMigrate: true` on a worker, pool or job client runs `migrate()` once before its first enqueue, prepare or admin read. It is off by default so enqueue-only roles keep working.

`isRegularQueue`, `isCronQueue`, `isCronInitQueue` and `hasInputSchema` preserve literal names, concrete schemas and any inline handlers while narrowing variants. Contract guards do not invent handler functions; worker construction checks the required functions.

### The app's queue module

Queue files import providers, providers enqueue through the app's worker, and the worker needs the registry of queue files. `lazyWorker` builds the worker or pool on first use, so that import cycle never reads the registry while modules load and needs no `require()` or dynamic import. Read members when you call them (`workers.createJob(...)`); destructuring at module load builds the worker then.

```ts
// lib/queue.ts
import pg from 'pg'
import { createBetterWorkerPool, lazyWorker, pgPoolSize } from 'better-graphile-worker'
import { queues } from '../registries/queues'

const runners = { default: { concurrency: 10 }, background: { concurrency: 4 } }

export const workers = lazyWorker(() => {
  const pgPool = new pg.Pool({
    connectionString: process.env.DATABASE_URL,
    max: pgPoolSize(runners, { queues, defaultRunner: 'default' }) + 4 // + producer headroom
  })
  pgPool.on('error', (error) => logger.error('pg pool', { error: String(error) }))
  return createBetterWorkerPool({
    pgPool,
    queues,
    runners,
    defaultRunner: 'default',
    autoMigrate: true, // API-only processes enqueue without starting the pool
    shutdownGrace: 25_000, // your platform's drain window minus a margin
    hooks: { jobAttributes: ({ payload }) => tenantIds(payload) }
  })
})

// Worker entry: await workers.start(), then on SIGTERM:
export const stopWorkers = () => workers.stop({ probeDatabase: true, endPool: true })
```

Producers call `workers.createJob`, `workers.enqueueInTransaction` and `workers.jobs.*`; tests replace the module with a [harness](#testing) (`harness.createJob`). Development start hooks run `better-graphile-worker release-locks --all <url>`.

## Queues, defaults and batching

| Kind | Contract | Handler | Manual trigger |
| --- | --- | --- | --- |
| Regular | `inputSchema` | Function or `{ processFn }` | `createJob(name, input)` |
| Cron | `cron`, no schema | Function or `{ processFn }` | `createJob(name)` or `triggerCron(name)` |
| Cron-init | `cron` and `inputSchema` | `{ initFn, processFn }` | `triggerCron(name)` runs `{name}_cron-init`; `createJob(name, input)` runs the processor |

A library queue is a Graphile task identifier. `serial: true` sets its Graphile serialization queue name to the task name; a string selects a shared serialization queue. `cron` accepts a string, readonly string array or Graphile matcher. Multiple schedules have distinct identifiers, including with a custom `cronOptions.identifier`.

Defaults follow explicit job options, then `deriveJobOptions` (or cron options for cron operations), then queue defaults, then `defaultMaxAttempts`, then the library default of 4. `delay: '5s'` (or milliseconds) runs a job no earlier than that long after the enqueue; an explicit `runAt` wins. Native schedules and manual cron triggers inherit serial queues, priority and retry defaults. Native Graphile cron does not support queue flags; manual triggers do. `backfillPeriod` belongs to native scheduling. Graphile uses the database clock unless `graphile.useNodeTime` is enabled.

A plain cron queue (no `inputSchema`) is serial by default, so a tick that outlasts its period waits for the previous one instead of running next to it; `serial: false` lets ticks overlap. A short-period maintenance cron usually also wants a `timeout` shorter than its period and `maxAttempts: 1`, since the next tick retries anyway.

`createJob` creates one job even for array schemas. `createJobs` accepts a readonly array and performs one atomic SQL statement after validating every input; failures include the item index. Shared `jobKey` and `jobKeyMode` are unavailable in batch options; per-item keys come from `deriveJobOptions` (below). Within one batch, keys must be distinct and every keyed item must use the same mode, `replace` or `preserve_run_at`. Ids are returned in input order. Batches are never automatically chunked, since that would change atomicity. Keyed array jobs replace a single payload consistently, regardless of tracing.

A cron-init queue can set `spread` (such as `spread: '45m'`), and `createJobs` / `prepareJobs` accept `{ spread }`, to stagger a batch's `runAt` across that window in stratified jittered slots — including a single-item batch — so scheduled fan-outs do not all run at once. `spread` adds to any batch `runAt`, `delay`, or derived `delay`; direct `createJob` calls on the same queue run immediately without spread.

`shouldSkipEnqueue({ queue })` returning true produces `null` for one job and `[]` for a batch. Named functions in `jobs` are stable, enumerable and frozen.

## Lanes, transactions and long-running jobs

`deriveJobOptions` computes `queueName`, `jobKey`, `jobKeyMode`, `priority`, `flags`, `delay`, `idempotencyKey` and `idempotencyTtl` from each job's wire input (`z.input`), so callers cannot forget them; a derived `queueName` overrides `serial`. It must be synchronous and pure; errors reject the enqueue and reach `onEnqueueFail`. Precedence is explicit job options, then derived options, then queue defaults (`serial`, `priority`, `flags`), then `defaultMaxAttempts`. It applies to every enqueue: `createJob`, `createJobs`, `jobs.*`, `ctx.createJob(s)`, `prepareJob(s)`, `enqueueInTransaction`, `enqueueByName` and cron-init fan-out, so call sites pass no key of their own. A `jobKey` only holds while its job is pending: a repeated tick creates another job once the previous one is running or has completed. Use an [idempotency key](#idempotency-keys) to hold the key for a period of time instead. Plain cron queues have no input and cannot derive options.

```ts
const advanceRun = defineQueue({
  name: 'advanceRun',
  inputSchema: z.object({ shopId: z.string(), runId: z.string() }),
  // One job at a time per shop; one pending job per run.
  deriveJobOptions: ({ shopId, runId }) => ({ queueName: `shop:${shopId}`, jobKey: `run:${runId}` }),
  processFn: async ({ runId }, ctx) => {
    const deadline = Date.now() + 45_000
    for (;;) {
      const step = await engine.advance(runId, { signal: ctx.signal })
      if (step.kind === 'done') return
      if (step.kind === 'wait') return ctx.continue({ runAt: step.until })
      if (ctx.signal.aborted || Date.now() > deadline) return ctx.continue()
    }
  }
})
```

### Handlers that read current state

A payload is a snapshot from enqueue time. With a `jobKey` in `replace` mode, a pending job keeps only the last payload, so facts carried in earlier payloads are dropped. Put ids in the payload and read the current state in the handler; then any run, however late or merged, does the right thing. A debounce is a key, `replace` and a `delay`, declared once on the queue:

```ts
const exportDeal = defineQueue({
  name: 'exportDeal',
  inputSchema: z.object({ dealId: z.string() }),
  // Five seconds after the last change, one export reads the deal as it is then.
  deriveJobOptions: ({ dealId }) => ({ jobKey: `export-deal:${dealId}`, jobKeyMode: 'replace', delay: '5s' }),
  processFn: async ({ dealId }) => exportCurrent(await loadDeal(dealId))
})
```

A recovery sweep that must not postpone a pending export passes `{ jobKeyMode: 'preserve_run_at' }`. Use a `jobKey` to merge pending work, and an [idempotency key](#idempotency-keys) to run something at most once in a period even after it ran.

### Idempotency keys

`idempotencyKey` enqueues at most one job per key and queue within `idempotencyTtl`, even after that job ran, completed or failed. A duplicate enqueues nothing and returns the original job's id; that job may no longer exist. The TTL counts from the first enqueue and defaults to 30 days. Pass milliseconds or a whole number with a unit: `'90s'`, `'30m'`, `'2h'`, `'7d'`.

```ts
const syncBank = defineQueue({
  name: 'syncBank',
  inputSchema: z.object({ userId: z.string() }),
  // At most one bank sync per user every 2 hours.
  deriveJobOptions: ({ userId }) => ({ idempotencyKey: `bank:${userId}`, idempotencyTtl: '2h' }),
  processFn: async ({ userId }) => { /* ... */ }
})
await worker.jobs.syncBank({ userId }) // enqueues
await worker.jobs.syncBank({ userId }) // returns the same id, enqueues nothing
await worker.createJob('sendEmail', input, { idempotencyKey: `welcome:${userId}` })
```

- Keys are scoped to the queue: the same key on two queues creates two jobs. A cron-init `triggerCron` keys the `{name}_cron-init` task.
- Concurrent producers with the same key create one job; the others wait for it to commit and get its id.
- The key is checked before `jobKey`. A duplicate does not replace or reschedule a pending job with the same `jobKey`. A new key enqueues through Graphile as usual, and records whichever job `jobKey` produced.
- Batches take per-item keys from `deriveJobOptions`; `createJobs` options accept `idempotencyTtl` but no shared `idempotencyKey`. A key repeated within a batch returns the first item's id. Cron-init fan-out with a derived key processes each item once per TTL.
- Enqueue without the key to force a run. A continuation keeps running the same job and does not touch its key.
- Return types are unchanged; a duplicate looks like a successful enqueue. Prepared statements return a `deduplicated` column when a key applies, and producer spans record `job.deduplicated`.
- Keys live in the `bgw_idempotency_keys` table in the Graphile schema, created by `migrate()`. Worker maintenance deletes expired keys. An enqueue-only role needs `SELECT`, `INSERT`, `UPDATE` and `DELETE` on that table.
- The test harness records keys in `enqueued[].options` but does not deduplicate.

`prepareJob` and `prepareJobs` validate, derive options and build the envelope, then return SQL (`text`, scalar `values`) instead of enqueueing. Run it in your own transaction so a state change and its job commit together. Prepare before opening the transaction; the statement has no effect until executed. Check for one non-null `id` per input inside the transaction: Graphile 0.17.3 can return fewer jobs if a worker locks a job whose key the enqueue is replacing. `prepareJobs` returns its rows in input order. No rows are expected when `shouldSkipEnqueue()` applied (`skipped: true`) or the batch is empty. `onEnqueueFail` covers prepare errors only; execution errors surface in your transaction. Run `migrate()` first.

`prepareJob` also takes one job as an object, `prepareJob({ task, payload, ...options })`, the same `JobRequest` that `worker.enqueueInTransaction` takes below. A union of jobs across queues then prepares without a branch per queue.

```ts
import { runPreparedJob } from 'better-graphile-worker/prisma'

const job = await worker.prepareJob('advanceRun', { shopId, runId })
// Prisma 8
await db.transaction(async (tx) => {
  const run = await tx.orm.public.Run.where({ id: runId, status: 'sealed' }).updateFirst({ status: 'approved' })
  if (!run) throw new Error('The run is no longer sealed')
  const [jobId] = await runPreparedJob(tx, job)
})
// Prisma 7
await prisma.$transaction(async (tx) => {
  await tx.run.update({ where: { id: runId, status: 'sealed' }, data: { status: 'approved' } })
  const [jobId] = await runPreparedJob(tx, job)
})
// node-postgres: await client.query(job.text, job.values) between BEGIN and COMMIT
```

`runPreparedJob` takes a Prisma 7 or Prisma 8 transaction as it is, and returns the job ids in input order (none when skipped or empty). A single job that lost that key race is run again in the same transaction, up to two more times; the rerun sees the locked job and frees its key. A batch, or a job that keeps losing, throws `EnqueueCountError` (with `queue`, `expected` and `actual`), which rolls the transaction back; retry the transaction. With another client, pass your own transaction seam: any object whose `$queryRawUnsafe(query, ...values)` resolves to the rows (`RawQueryClient`), generic like Prisma 7's or not. A client that has this method always runs through it. The rows are checked at runtime. The package does not depend on Prisma.

Pass `{ required: true }` when the transaction must not commit without its jobs: a statement skipped by `shouldSkipEnqueue()` then throws `EnqueueSkippedError` instead of returning no ids. Immediate enqueues rerun the same race: a keyed batch runs in its own transaction and rolls back before each rerun, so a final `EnqueueCountError` means nothing was enqueued.

A keyed enqueue inside a transaction holds that job's row lock until the transaction commits, so transactions that enqueue the same key commit one at a time. Keep such transactions short, or enqueue after commit when the job need not be atomic with the write.

For one job, `worker.enqueueInTransaction(tx, job, { required })` prepares and runs it in one call and returns its id (null when skipped). The job is an object whose `task` selects the queue and types `payload`, so a union of jobs across queues (`JobRequest<typeof queues>`) passes without casts. `transactionalJobKeyMode` on the worker, pool or job client sets the `jobKeyMode` for these jobs when they have a `jobKey` and no mode of their own; other enqueue paths keep Graphile's `replace`.

```ts
const workers = createBetterWorkerPool({ pgPool, queues, runners, transactionalJobKeyMode: 'unsafe_dedupe' })

// Prisma 8; on Prisma 7, call it the same way inside prisma.$transaction.
await db.transaction(async (tx) => {
  await tx.orm.public.Run.where({ id: runId }).updateFirst({ status: 'approved' })
  // advanceRun derives its key, which then uses unsafe_dedupe.
  await workers.enqueueInTransaction(tx, { task: 'advanceRun', payload: { shopId, runId } }, { required: true })
})
```

`ctx.continue({ runAt? })` ends the run successfully and enqueues the same job again: same task, wire input, lane, key, priority, flags and `max_attempts`, with fresh attempts. Completed steps and the latest progress carry over; cron metadata does not. The continuation is a new job with a new id. The enqueue and "never retry this run" commit in one transaction, so a crash or error after `continue()` cannot produce a retry next to the continuation. Code after it never runs; do not swallow its rejection in a `try/catch`, and call it once per run. If the handler catches it and throws anyway, the run still counts as continued and the worker logs `job.error_after_ending`. It also works in `initFn`, which then runs again later. `onJobFinished` reports `status: 'success'` with `continued: true`. Use it for time slices (shorter than your platform's shutdown drain time) and for waits such as rate limits, instead of throwing, which spends an attempt (see `RetryAtError` for choosing its time). Keep cursors and other business state in your own tables; `ctx.progress` is for status that others read.

Re-adding a key held by a running job clears that job's key and exhausts its attempts, so it will not be retried if it later fails. Only the job's own continuation should reuse its key. If another producer has already replaced a running job's key, its continuation remains unkeyed and does not overwrite the replacement.

To give workloads their own concurrency, use a [worker pool](#worker-pools).

### Worker pools

A worker pool runs one worker per runner, so a burst of background jobs cannot take the slots a latency-sensitive queue needs. Each queue names its `runner`, or goes to the pool's `defaultRunner`; the pool requires options for every runner its queues use. Without a `defaultRunner`, every queue must name one.

```ts
const sendReply = defineQueue({ name: 'sendReply', runner: 'turn', inputSchema: z.object({ id: z.string() }), processFn })
const nightlyDigest = defineQueue({ name: 'nightlyDigest', runner: 'background', cron: '0 3 * * *', processFn })
const queues = defineQueues([sendReply, nightlyDigest])

const runners = {
  turn: { concurrency: 10, pollInterval: 100, secondLookOnNotify: 10 },
  background: { concurrency: 4, pollInterval: 1000 }
}
const pgPool = new Pool({ connectionString, max: pgPoolSize(runners) + 4 }) // + producer headroom
const workers = createBetterWorkerPool({ pgPool, queues, runners, completedJobs: { maxPerQueue: 50 } })
await workers.start()
await workers.jobs.sendReply({ id })
```

`runners` may also list runners no queue uses. Such a runner stays idle: it is never started and holds no connections, and `workers.runners` has no entry for it. So one fixed runner map fits every registry a process may load, such as a test registry with a few queues or an API process with none. A pool over an empty registry enqueues nothing, and its `start()` idles until `stop()`. A queue that names a runner missing from `runners` is still an error.

```ts
const runners = { interactive: { concurrency: 6 }, background: { concurrency: 4 } }
// Counts only the runners that have queues, + producer headroom.
const pgPool = new Pool({ connectionString, max: pgPoolSize(runners, { queues, defaultRunner: 'background' }) + 4 })
const workers = createBetterWorkerPool({ pgPool, queues, runners, defaultRunner: 'background' })
```

A runner takes `concurrency`, `pollInterval`, `secondLookOnNotify`, `prefetch` and `graphile`; every other option is shared, and a pool-level `prefetch` is the default runners override. `getQueueDefinitions()` gives each queue's `runner`, with the `defaultRunner` filled in. Enqueueing, `getJob`, `listJobs` and the other admin methods cover all queues, and `getCompletedJobs()` returns the history of every runner. `start()`, `stop()`, `waitUntilStopped()` and `runOnce()` apply to all runners; if one runner fails to start, the others are stopped again. A runner that Graphile stops by itself [restarts](#when-graphile-stops-a-worker) alone; the others keep running. `workers.runners.turn` is that runner's own worker. `pgPoolSize(runners)` is each runner's concurrency plus its LISTEN connection, plus one maintenance connection the runners share; `pgPoolSize(runners, { queues, defaultRunner })` counts only the runners that have queues. The CLI accepts a pool.

Each started runner holds Graphile's LISTEN client for as long as it runs, which Graphile opens per worker and cannot share between runners, and the runners share one connection for maintenance. A job slot uses a connection only while its job queries. `pgPoolSize(runners)` is the size at which no job ever waits for a connection. When jobs mostly wait on other work (HTTP calls, LLMs), a smaller pool is fine, but it must exceed `runners + 1` plus the queries that run at once, or jobs wait on connections the runners never release; every runner you add costs one more. `start()` throws when the pool's `max` is below `runners + 2`, which could never fetch a job. Through PgBouncer, LISTEN needs a session-mode connection.

Every worker on a database wakes on each new job, and Graphile's fetch locks every available serial lane, not only its own queues' lanes. A worker that is fetching for another queue can hide a lane's job from the worker that should take it, which then waits for its next poll. `secondLookOnNotify: milliseconds` fetches once more that long after each new-job notification. It costs one extra fetch per insert; set it on runners where poll latency matters. It works on `createBetterWorker` too.

A serial lane's next job starts as soon as the previous one finishes: the worker completes a lane job itself, which frees the lane, and fetches again. Graphile would complete it in a batch after the task returns and send no notification, so the next job waited for a poll; that is why `pollInterval` now defaults to 1 second. It still bounds how late a delayed job or a retry starts.

`prefetch: n` fetches and locks up to `concurrency + n` jobs at once (Graphile's `localQueue.size`), so the next job is already local when a slot frees. That nearly doubles throughput on a runner of short jobs. **Do not use it on a runner whose queues use lanes** (`serial`, a derived `queueName`, or a plain cron queue): Graphile fetches the batch in one statement, which can take several jobs of one lane, and they then run at the same time. A runner with `prefetch` and such queues logs `worker.prefetch.lanes` at start. Prefetched jobs stay locked to this runner until it takes them, so another worker cannot run them meanwhile. A `localQueue` in your `graphile.preset` takes precedence.

Keep individual executions below 4 hours: Graphile can reclaim a live job beyond that threshold and run it a second time; a `timeout` below 4 hours enforces this. The startup log lists each queue with its effective timeout, `no timeout` included.

### Crash recovery

On its own, Graphile keeps a job and its serial lane locked for at least 4 hours after a hard crash (OOM, `SIGKILL`). Started workers shorten that to about `staleAfter`, 5 minutes by default. This is also what happens to running jobs after every deploy that exits before `stop()` resolves (see [shutdown](#lifecycle-and-observability)): with one replica, they wait out `staleAfter` after the new process starts. In development, a short setting such as `{ heartbeatInterval: 2_000, staleAfter: 6_000 }` keeps restarts quick.

```ts
const worker = createBetterWorker({
  pgPool,
  queues,
  crashRecovery: { heartbeatInterval: 30_000, staleAfter: 300_000 } // the defaults; `false` turns it off
})
```

Each started worker records a heartbeat every `heartbeatInterval` milliseconds and, after each one, looks for workers whose last heartbeat is older than `staleAfter`. The sweep unlocks their jobs and lanes with the error `Worker <pool id> stopped sending heartbeats (crashed or blocked); released by crash recovery`, and Graphile retries them with its normal backoff. The crashed run keeps its attempt, so a job that keeps running out of memory eventually fails permanently and shows up as failed in `listJobs`. When the released run was the job's last attempt, the sweeping worker calls [`onPermanentFailure`](#when-a-job-fails-for-good) with `reason: 'worker_lost'`. Released jobs are also logged as `worker.crash_recovery.released` warnings. Any number of instances can sweep at once.

The risk is a worker that is alive but cannot heartbeat for `staleAfter`. It looks dead, so its job runs a second time while the first run is still going, even in a serial lane. The heartbeat holds its own pool connection, so busy jobs cannot starve it, but it shares the event loop with your handlers. A handler that blocks the event loop synchronously (CPU-bound work, synchronous I/O) for `staleAfter` stops it. Keep `staleAfter` well above your longest synchronous stretch, or turn crash recovery off for that worker. A worker that comes back logs `worker.crash_recovery.presumed_dead`. When it finishes the job, Graphile deletes it, even if another worker is still running it. With `jobOutcomes` on, the worker completes jobs itself only while it holds the lock, so the job survives. `staleAfter` must be at least three heartbeat intervals.

- Only started workers heartbeat. Jobs held by `runOnce()`, by workers with `crashRecovery: false` or by workers on an older version of this library are left to Graphile's 4-hour scan, or to `releaseLocks()`.
- `worker.releaseLocks()` releases now what crash recovery would: jobs and lanes of owners whose heartbeat is older than `staleAfter`, and of owners with no heartbeat whose newest lock is older than that. `releaseLocks({ all: true })` releases every lock, for when nothing else runs, such as before a development server starts. Both keep the attempt spent. The CLI has `release-locks [--all]`, and the package's `better-graphile-worker release-locks [--all] [--schema <name>] [connection string]` binary needs no queue registry, so a start hook can run it without the app's code or secrets.
- Handlers wait for the worker's first heartbeat before they run.
- The heartbeat runs in the maintenance loop, which every started worker (or worker pool, for all its runners) runs every `heartbeatInterval` (30 seconds without crash recovery) on its own pool connection. Each pass also fails [waits](#waiting-on-child-jobs) on children that ended without reporting and deletes expired [job outcomes](#looking-up-a-job-after-it-finishes) and [idempotency keys](#idempotency-keys). `runOnce()` runs one pass when it finishes.
- Heartbeats live in `bgw_worker_heartbeats` in the Graphile schema. If this library's tables are missing on start and the worker's role cannot create them, the worker logs `worker.maintenance.disabled` and runs without maintenance; with `crashRecovery` or `jobOutcomes` set explicitly, `start()` fails instead. Stopped workers leave their row; a later sweep removes it.

### Timeouts

Graphile has no execution time limit: a hung handler holds its lock and its lane until it returns, and after 4 hours Graphile can reclaim the job and run it a second time. So an attempt times out after `defaultTimeout`, 3 h 50 min unless you set it on the worker. Set `timeout` (milliseconds) on a queue to override it, and `false` on either for no limit.

```ts
const exportRun = defineQueue({
  name: 'exportRun',
  inputSchema: z.object({ runId: z.string() }),
  timeout: 60 * 60_000,
  processFn: async ({ runId }, ctx) => {
    await fetch(`https://exports.example.com/${runId}`, { method: 'POST', signal: ctx.signal })
  }
})
const worker = createBetterWorker({ pgPool, queues, defaultTimeout: 20 * 60_000 })
```

The clock covers one attempt: each retry and each continuation starts a fresh one, and a cron-init queue's timeout also applies to its `initFn`. There is no per-job override; give jobs with different limits their own queues. When the time is up, `ctx.signal` aborts with a `JobTimeoutError` as its `reason`, and the attempt fails with `JobTimeoutError` whether or not the handler stops. Graphile releases the lock and lane at once. Normal retry rules apply, so the timeout spends an attempt and backs off, and on the last attempt it is a permanent failure. `onJobFinished` and the `job.completed` log report `errorType: 'JobTimeoutError'`, and Graphile stores the message as `last_error`. `getQueueDefinitions()` shows each queue's effective timeout.

JavaScript cannot kill a function. A handler that ignores its signal keeps running, detached, in your process; a retry can run next to it. Everything it starts through the context after the timeout is refused with `JobTimeoutError`: `ctx.step.run`, `ctx.progress.set` and `flush`, `ctx.continue()`, `ctx.createJob` and `ctx.createJobs`. A checkpoint or progress write already in flight lands only if it commits before the failure is recorded; it can never be written into a later attempt. Raw `ctx.helpers` and your own side effects are not guarded, so pass `ctx.signal` to HTTP and database clients and check it in loops. When the detached handler finally settles, a `job.timed_out_handler_settled` warning is logged. Synchronous code that never yields blocks the event loop, so no timeout can fire.

`ctx.continue()` after the timeout is refused, so keep time slices well inside it. A continuation that is already committing when the timeout fires wins, and the run counts as continued. During shutdown, `ctx.signal` aborts with Graphile's own reason after [`shutdownGrace`](#lifecycle-and-observability), or 5 seconds without it; `ctx.continue()` still works then. A hung handler cannot hold up `stop()` past its timeout: the attempt fails and shutdown proceeds without waiting for the detached handler.

## Payloads and failure policy

Producer inputs use `z.input`; consumers receive `z.output`. Both use async parsing, including async refinements and transforms. Validation runs before enqueue by default and again on the consumer because other producers can write jobs. Cron-init validates each returned input once during enqueue; it never enqueues transformed outputs.

Wire inputs must contain plain JSON values: strings, finite numbers, booleans, null, arrays and plain objects. Dates, bigints, functions, class instances, cycles and nested undefined values are rejected. Encode dates as strings at the producer; a schema can transform those strings into Dates in the handler. Root `undefined` is supported for optional/defaulted inputs and restored before parsing. `validateOnEnqueue: false` skips schema checks, but still enforces the JSON wire format. `payloadMode: 'json-compat'` on a worker, pool or job client passes inputs through `JSON.stringify` first, as producers before version 2 did: undefined fields are dropped, dates become ISO strings and `NaN` becomes `null`. Producer types are unchanged, so validation runs against the converted value.

All new jobs, including scheduled cron, use a version-2 envelope with payload, trace metadata, optional checkpoints and progress in separate fields. Business fields named `__trace`, `traceparent`, `__bgw`, `steps` or `progress` survive inside the payload. Only this format is accepted. Raw Graphile producers must supply the current envelope; prefer instance enqueue methods.

Input-schema failures and `NonRetriableError` are permanent. A `ZodError` thrown by your handler, such as validating a downstream response, follows normal retry behavior.

Graphile waits `exp(attempts)` seconds between attempts, so five attempts are spent about 85 seconds after the first failure, and a two-minute outage downstream fails every job that ran in it. `retryDelay` sets the wait on the queue: entry `n` is the wait after attempt `n`, and the last entry repeats.

```ts
const extractText = defineQueue({
  name: 'extractText',
  inputSchema: z.object({ fileId: z.string() }),
  maxAttempts: 5,
  retryDelay: ['1m', '5m', '30m', '2h'],
  processFn
})
```

It works like `RetryAtError` below, for every failure that is not permanent, and a thrown `RetryAtError` wins. To choose the time per failure, throw `RetryAtError` with the time and the original error:

```ts
import { RetryAtError } from 'better-graphile-worker'

processFn: async ({ connectionId }, ctx) => {
  try {
    await syncBank(connectionId)
  } catch (error) {
    if (!(error instanceof RateLimitError)) throw error
    const delays = [60_000, 3_600_000, 86_400_000, 7 * 86_400_000]
    const delay = delays[Math.min(ctx.attempt, delays.length) - 1]!
    throw new RetryAtError(new Date(Date.now() + delay), { cause: error })
  }
}
```

It spends the attempt like any other failure: on the last attempt the job fails permanently, `onPermanentFailure` runs and the time is ignored. Logs, `onJobFinished` and Graphile's `last_error` record the cause's name and message, and the scheduled time appears as `retryAt` in `onJobFinished` and `retry_at` in the `job.completed` log. Completed steps and progress carry over. The job keeps its id. The time is a lower bound: if it is sooner than Graphile's own backoff for that attempt (`exp(min(attempt, 10))` seconds, about 3 s after the first attempt, 55 s after the fourth and at most about 6 h), the job waits for the backoff instead. A waiting job does not hold its serial lane, so later jobs in the lane run before it. Re-adding its `jobKey` while it waits replaces it as usual: new input, no steps, attempts reset and the wait cancelled. To wait without spending an attempt, use `ctx.continue({ runAt })`; to stop retrying, throw `NonRetriableError`.

### When a job fails for good

An app row that mirrors a job ("pending" until the job settles it) needs to know when the job will never run again, including when no handler finished it. Give the queue an `onPermanentFailure`, beside `processFn` inline or in its handler registry entry (`{ processFn, onPermanentFailure }`); a shared contract cannot carry one:

```ts
const extractText = defineQueue({
  name: 'extractText',
  inputSchema: z.object({ fileId: z.string() }),
  processFn,
  onPermanentFailure: async ({ fileId }, { reason, error }) => {
    await markExtractionFailed(fileId, reason)
  }
})
```

It receives the wire input (`z.input`, since parsing may be what failed) and the event the instance-wide `hooks.onPermanentFailure` gets, which runs after it. `reason` says how the last attempt ended: `error`, `timeout`, `non_retriable` (including an invalid payload), `worker_lost` (crash recovery or `releaseLocks` released it), `shutdown` (cut off after `shutdownGrace`) or `failJobs`. Both run in the process that noticed, which for `worker_lost` is whichever worker swept, so register the queue there too. A cron-init queue's hook covers its jobs, not a failed `initFn`, which reaches the instance hook only. It can run more than once for a job, so make it idempotent; its errors are reported and change nothing.

- `permanentFailure: 'discard'` is an explicit choice: acknowledge non-retriable jobs and let Graphile delete them. Failure history then exists only in hooks and the optional local history.
- `permanentFailure: 'retain'` is the default. It marks the locked job's budget exhausted, then lets Graphile record the original error and unlock it. It remains visible in PostgreSQL after restart. `retryJobs` resets attempts to zero; a retained non-retriable job has a reduced attempt limit, so an explicit retry grants another attempt. Ordinary exhausted retries remain in PostgreSQL under either policy.

Continuation, retention, retry scheduling, checkpointing, waits, job outcomes, progress, crash recovery and payload debugging use an isolated adapter for Graphile 0.17's private jobs table. The peer range is bounded accordingly; upgrades require its PostgreSQL regression suite.

## Context and durable steps

Contexts include `jobId`, the task `queue`, `attempt`, `maxAttempts`, `logger`, `span`, `signal` (aborted on shutdown or [timeout](#timeouts)), raw Graphile `helpers`, typed `createJob`/`createJobs`, `continue`, `step`, `progress`, and `cron` metadata (`ts: Date`, optional `backfilled`). Cron-init contexts use the suffixed task name.

```ts
const user = await ctx.step.run('fetch-user-v1', async () => {
  return { id: payload.userId, email: 'person@example.com' }
})
await ctx.step.run('send-email-v1', async () => {
  await sendEmail(user.email) // void is restored as undefined on replay
})
```

Completed steps return their cached result on retry. Concurrent calls with the same ID share pending work. Different checkpoints are serialized and patched atomically in PostgreSQL, and writes require the worker's current lock. A failed checkpoint is never treated as completed. Step IDs such as `toString` and `__proto__` work normally.

Default results must preserve their type through JSON. TypeScript rejects Date and unsupported result types, and runtime validation catches unsafe JavaScript values. To preserve richer values, pass a codec whose decode validates stored data:

```ts
import { z } from 'zod'
const when = await ctx.step.run('timestamp-v1', () => new Date(), {
  encode: date => date.toISOString(),
  decode: wire => new Date(z.string().parse(wire))
}) // Date on both fresh execution and replay
```

Use the same result type and codec for every use of an ID. Version IDs when the stored format changes. Checkpoints cannot guarantee exactly-once external effects: a process can crash after an effect but before its checkpoint. External effects must be idempotent. Steps memoize results; to wait for other jobs, see [Waiting on child jobs](#waiting-on-child-jobs). For a durable sleep, use `ctx.continue({ runAt })`.

## Lifecycle and observability

Concurrent `start()` calls share startup; stop during startup waits and shuts down the resulting runner. Starts during shutdown wait for completion. `runOnce()` requires an idle instance and cannot overlap another run. Call `stop()` and then `pgPool.end()` when finished.

`stop()` stops fetching and gives running jobs `shutdownGrace`, 25 seconds by default, which fits the 30 seconds most platforms give a stopping process. Set it to your platform's drain window minus a margin:

```ts
const workers = createBetterWorkerPool({
  // ...
  shutdownGrace: 55 * 60_000 // a one-hour drain window
})
``` Running jobs get that long. `ctx.signal` aborts when it ends, and jobs still running 500 ms later are failed and unlocked at once (their attempt spent, as a crash would), so `stop()` resolves and another worker can retry them without waiting for crash recovery. A job cut off on its last attempt reaches `onPermanentFailure` with `reason: 'shutdown'`. A handler that ignores its signal keeps running, detached, until the process exits. If the process exits before `stop()` resolves anyway, its jobs stay locked until [crash recovery](#crash-recovery) releases them. `shutdownGrace: false` leaves Graphile's own behaviour: `ctx.signal` aborts after 5 seconds and `stop()` waits with no limit.

`stop({ timeout: milliseconds })` rejects with `ShutdownTimeoutError` if the deadline expires. Shutdown continues, the runner stays tracked, and a subsequent `stop()` or `waitUntilStopped()` can await it. Timers and optional signal listeners are cleaned up. Graphile's graceful-shutdown/abort options remain available under `graphile`, and its `gracefulShutdownAbortTimeout` wins over `shutdownGrace`.

When the database goes away, Graphile's stop waits forever on queries that will never return. `stop({ probeDatabase: true })` waits only while the database answers: it opens a fresh connection outside the pool every second and runs `SELECT 1`, and rejects with `DatabaseUnreachableError` once a probe gets no answer within 2 seconds. Tune both with `probeDatabase: { interval, timeout }` in milliseconds. A server that answers with an error, such as too many connections, counts as reachable, so a busy database never cuts a shutdown short. A fast stop finishes before the first probe. Shutdown continues in the background, as after a timeout. The pool is still yours: after `DatabaseUnreachableError`, its checked-out clients may never be released, so don't wait for `pgPool.end()`:

```ts
try {
  await workers.stop({ probeDatabase: true })
  await pgPool.end()
} catch (error) {
  if (!(error instanceof DatabaseUnreachableError)) throw error
  void pgPool.end() // the database is gone; exit without waiting
}
```

`stop({ probeDatabase: true, endPool: true })` does the same in one call, for a process that exits next: it ends the pool after the stop, or without waiting after `DatabaseUnreachableError`, which it still rejects with.

Hooks include `createLogger`, `onJobFinished`, `onPermanentFailure`, `onEnqueueFail`, [`onRunnerStopped`](#when-graphile-stops-a-worker), `shouldSkipEnqueue` and `jobAttributes`. Observer hooks may return promises and are awaited; their errors are reported separately without changing acknowledgement or replacing a job error. Logger failures get a fallback. Keep observers quick: a slow observer still delays completion. A failed attempt's `job.completed` log carries `error_type` and `error_message` (trimmed to 500 characters); `onJobFinished` gets the full `errorMessage`. `onPermanentFailure` runs for [every way a job fails for good](#when-a-job-fails-for-good) and receives the job's `payload` so you can tag reports with tenant ids; it may contain personal data, so forward only what you need. `jobAttributes: ({ queue, payload }) => ({ organization_id: payload.organizationId })` returns attributes to set on each job's span, pass to `createLogger` as `attributes` (the default logger adds them to every line) and add to `onJobFinished`; it is synchronous, and a throwing hook adds nothing. `onJobFinished` also reports `waitMs`, how long the job waited past its `run_at` before its handler started, by this process's clock against the database's. `shouldSkipEnqueue({ queue })` is a behavioral decision; its errors propagate.

Each instance captures `otel: { api }` (or detects the optional peer). Creating another instance cannot change its adapter. Pass `{ api: null }` to disable tracing. `otel: { api, metrics: true }` also records queue metrics on the `graphile-worker` meter: `graphile_job_total` and `graphile_job_duration_ms` (by `queue` and `status`), `graphile_job_permanently_failed_total` (every path that fails a job for good), `graphile_job_wait_ms` and `graphile_job_enqueue_fail_total` (by `queue`). A job client records only enqueue failures. `queueMetricDefinitions` lists these metrics (name, kind, unit, description and attribute keys, with values where the set is closed) for an app's metric catalog. Metrics are recorded before your hooks run, and a failing meter does not change job outcomes. Producer/consumer spans link through valid W3C trace contexts, including unsampled flags. Tracing method failures do not change job outcomes. Configure tracing through the instance options.

### When Graphile stops a worker

Graphile can stop a worker by itself, for example when it cannot record a job's completion during a database outage. The worker then starts a new runner, and keeps trying while the database is unreachable:

```ts
createBetterWorker({
	// ...
	restart: { delay: 1_000, maxDelay: 30_000 } // the defaults; `false` turns it off
})
```

It logs `worker.runner.stopped` as an error, with Graphile's reason in `error`, and tries again after `delay` milliseconds. Each failed try logs `worker.runner.restart_failed` and doubles the wait, up to `maxDelay`; success logs `worker.runner.restarted`. All three carry `runner` (in a pool), `restart_attempt` and, before a try, `restart_in_ms`.

To report the stop, for example to an error tracker, use the `onRunnerStopped` hook rather than matching the log. It fires once per stop Graphile made by itself, before the first restart try, with `runner` (undefined for a single worker), the `error` (usually a `WorkerStoppedError` whose `cause` is Graphile's reason), `restartAttempt` and `restartInMs`. Failed restart tries do not call it again. The restart does not wait for it, and its errors are reported without affecting the restart.

```ts
hooks: {
	onRunnerStopped: ({ runner, error }) => reportError(error, { runner })
}
```

- `promise` and `waitUntilStopped()` stay pending through restarts. They settle only when `stop()` finishes, and `stop()` also cancels a restart that is waiting.
- Only restarts retry. If the database is unreachable when you first call `start()`, it rejects.
- The job whose completion could not be recorded stays locked by the stopped runner, and so may jobs it had prefetched. With crash recovery, they are released once that runner's heartbeat is `staleAfter` old (5 minutes by default) and run again as a failed attempt. Without it, Graphile's 4-hour scan releases them. Make their external effects idempotent.

With `restart: false`, `onRunnerStopped` is not called: `promise` and `waitUntilStopped()` reject with `WorkerStoppedError` instead, whose `cause` carries Graphile's reason. A pool then stops its other runners too, and nothing starts them again. Watch `promise`, and exit or call `start()` again:

```ts
await workers.start()
workers.promise.catch((error) => {
	logger.error('worker stopped', { error })
	process.exit(1)
})
```

## Administration, CLI and testing

```ts
await worker.getJobStats()
const first = await worker.listJobs({ limit: 50, state: 'failed', includePayload: false })
const last = first.at(-1)
if (last) await worker.listJobs({ limit: 50, state: 'failed', includePayload: false, before: last.cursor })
await worker.retryJobs(['123'])
await worker.failJobs(['123'], 'gave up') // also calls onPermanentFailure
await worker.getJobProgress('importOrders', '123')
await worker.getJobByKey('file-text:abc') // the live job with this jobKey, payload included, or null
await worker.removeJob('file-text:abc') // Graphile's removeJob: its id, or null
await worker.deleteFailedJobs('30d') // permanently failed jobs not updated for 30 days
await worker.enqueueByName(name, payload) // a name known only at runtime, validated like createJob
worker.getQueueDefinitions()
```

`enqueueByName` takes an untyped name and payload, for admin routes and scripts. A cron queue, or a cron-init queue without a payload, triggers its cron run; anything else goes through `createJob`. `listJobs({ key })` filters by `jobKey`. Listed jobs, `getJobStats()` rows and the completed-jobs history name the Graphile task `queue`. A listed job's `lane` is its serial lane.

`pending`, `running` and `failed` are current PostgreSQL states. `recentCompleted` and `recentFailed` count entries in this instance's optional bounded history (`completedJobs: { maxPerQueue: 50 }`); they are neither durable nor lifetime totals. That history is kept in memory by the process that ran the jobs: an API process that runs no jobs has an empty one, and two worker pods each have their own. For a durable record per job, use [job outcomes](#looking-up-a-job-after-it-finishes). Database failures cannot be hidden by local history.

Metadata uses Graphile's public `jobs` view. `includePayload` defaults to false and returns null payloads. Set it to true to add the private-table debugging join and inspect business payloads. Listing validates integer limits (0–1000), offsets and states. Use the returned `cursor` to retain PostgreSQL timestamp precision; the display `createdAt` loses sub-millisecond precision. Cursor and offset cannot be combined. Counts scan current jobs; avoid unnecessary high-frequency polling on large queues. Schema identifiers, including uppercase names, are quoted consistently.

### Looking up a job after it finishes

Graphile deletes a job once it succeeds. Set `jobOutcomes` on your workers to keep each job's final state in PostgreSQL, then look a job up by id from a worker or a job client:

```ts
const worker = createBetterWorker({
  pgPool,
  queues,
  jobOutcomes: { retention: 14 * 24 * 60 * 60 * 1000 } // milliseconds; defaults to 7 days
})
await worker.migrate()

const job = await producer.getJob(jobId)
switch (job.state) {
  case 'pending': // waiting for job.runAt
  case 'running':
  case 'retrying': // an attempt failed (job.lastError); the next one runs at job.runAt
  case 'waiting': // ended at ctx.step.triggerAndWait; job.waitingOn lists the unfinished children
    break
  case 'completed':
    break
  case 'continued': // ctx.continue() ended this run; job.continuedTo is the next run's id
    break
  case 'failed': // permanently: attempts exhausted, NonRetriableError or failJobs
    break
  case 'not_found': // never existed, deleted outside the worker, or its outcome expired
}
```

A job still in Graphile's table is reported from there, so a failed job that you retry reads `pending` again. Every state except `not_found` carries `queue` (the Graphile task identifier), `attempts`, `maxAttempts`, `createdAt` and `lastError`; finished states add `finishedAt`. Payloads are not stored.

With the option on, a worker completes a successful job itself: it deletes the job and writes its outcome in one transaction while holding the job's lock. A continuation's enqueue, its outcome and the old run's removal also commit together. So within the retention period, a completed or continued job always has an outcome. If that write fails, the attempt fails and is retried, as with a failed step checkpoint. A failure outcome that cannot be written is logged, not raised. A permanently failed job also stays in Graphile's table unless you chose `permanentFailure: 'discard'`.

Enable the option on every worker instance that processes jobs in the schema; an instance without it lets Graphile complete jobs and records nothing. Producers need no option: `getJob` reads live jobs either way, and recorded outcomes. Worker maintenance deletes expired outcomes. Worker roles need `SELECT`, `INSERT`, `UPDATE` and `DELETE` on the table; roles that call `getJob` need `SELECT` on it and on Graphile's `jobs` view.

### CLI

```ts
import { createCli } from 'better-graphile-worker/cli'
await createCli(worker)(process.argv.slice(2))
```

Commands: `list-queues`, `schema <name>`, `create-job <name> [json]`, `trigger-cron <name>`, `stats`, `list-jobs`, `get-job <id>`, `get-job --key <key>`, `retry <id>`, `fail <id>`, `release-locks [--all]`, `delete-failed <duration>`, `run-once`. `create-job` on a cron queue without a payload triggers its run, like `trigger-cron`. `--json` uses the same structured error path for argument and execution errors. Schema help describes producer input, including transforms.

Help, `list-queues` and `schema` only read the registry and never connect, so they work without a database. `createCli(worker, { migrate: true })` runs `worker.migrate()` before every other command, and only then. The `better-graphile-worker` binary has only `release-locks` (see [crash recovery](#crash-recovery)) and needs no registry.

### Testing

```ts
import { createTestHarness } from 'better-graphile-worker/testing'
const harness = createTestHarness(queues) // or one queue: createTestHarness([sendEmail])
await harness.process('sendEmail', { to: 'person@example.com' })
await harness.process('sendEmail', { to: 'person@example.com' }, { attempt: 5, maxAttempts: 5 }) // the last attempt
console.log(harness.logs, harness.enqueued, harness.continued)
```

Code under test that enqueues through your app's producer can use the harness's instead: `harness.createJob`, `createJobs`, `enqueueInTransaction` (the transaction is ignored) and `triggerCron` validate and derive options exactly as the worker does, and record into `enqueued`. `await harness.drain()` then runs every enqueued job that has not run yet, and the jobs those enqueue, in order until none is left, ignoring `runAt`; a cron-init trigger runs its `initFn` and enqueues its items. It throws the first job's error, or after `maxJobs` runs (default 1000), and resolves to how many ran. Continuations stay in `continued`.

```ts
mock.module('../lib/queue', () => ({ createJob: harness.createJob }))
await placeOrder(order)
await harness.drain()
expect(harness.enqueued.map((job) => job.queue)).toEqual(['chargeCard', 'sendReceipt'])
```

The harness invokes handlers directly without Graphile acknowledgement/retry hooks or PostgreSQL. Parsing, child enqueue validation and step replay share production code. Invocations get fresh IDs, attempt 1 and the queue's own `maxAttempts` unless the extras say otherwise. Supply the same `{ jobId: 'retry-1' }` explicitly to simulate retry; it replays checkpoints and returns the last progress, which each invocation keeps when it ends. Different queues never share checkpoints or progress. Waits run their children inline, once and in order, through the same validation and checkpoints; a child that throws is a failed result, without retries, and `timeout` is ignored. A waited child that calls `ctx.continue()` is rejected. Read a run's progress with `ctx.progress.get()` on the context `process` returns. `init` accepts only cron-init names and infers its returned inputs. Captured child jobs include queue, wire input and options. Narrowing `job.queue` also narrows its producer input payload; `context(name)` and the context returned by `process` preserve the selected literal name. For shared handler-free contracts, pass the registry as the second argument: `createTestHarness(contracts, handlers)`.

## Waiting on child jobs

A handler can enqueue child jobs and wait for their results. While the children run, the parent holds no worker slot, no lane and no attempt, for minutes or days.

```ts
const fetchAccount = defineQueue({
  name: 'fetchAccount',
  inputSchema: z.object({ accountId: z.string() }),
  outputSchema: z.object({ upserted: z.number() }), // types and validates the result
  maxAttempts: 10,
  processFn: async ({ accountId }) => ({ upserted: await sync(accountId) })
})

const syncBank = defineQueue({
  name: 'syncBank',
  inputSchema: z.object({ userId: z.string() }),
  processFn: async ({ userId }, ctx) => {
    const accounts = await ctx.step.run('list-accounts-v1', () => listAccounts(userId))
    const results = await ctx.step.batchTriggerAndWait(
      'fetch-all-v1',
      fetchAccount,
      accounts.map((accountId) => ({ accountId })),
      { timeout: 7 * 86_400_000 } // optional, milliseconds
    )
    for (const result of results) {
      if (!result.ok) throw result.error // ChildJobFailedError with the child's last error
      ctx.logger.info('fetched', { jobId: result.id, upserted: result.output.upserted })
    }
  }
})
```

`ctx.step.triggerAndWait(id, queue, input, options?)` waits on one child; `batchTriggerAndWait(id, queue, inputs, options?)` enqueues a batch atomically and returns results in input order. Each result is `{ ok: true, id, output }` or `{ ok: false, id, error }`, where `id` is the child's job id; a tuple of inputs returns a tuple of results. Pass the queue definition, as with `ctx.createJob`, in both registration styles. A handlers registry accepts only its own queues. The child's `deriveJobOptions` and defaults apply.

**This is replay, not suspension.** JavaScript cannot pause a function across processes. When children are still running, the run ends at the wait. When the last child finishes, the job runs again **from the top** with the same job id; completed steps and waits return their checkpoints, and the wait that ended the run returns its results. Everything before a wait runs again on every resume, so put side effects and slow reads in `ctx.step.run`, and keep the order of waits and steps deterministic. Wait IDs share the step ID namespace; version them like step IDs.

- **Results.** Only a final child state resolves a wait. A child that is retrying keeps the parent asleep; it fails when its attempts are exhausted, it throws `NonRetriableError`, it times out on its last attempt, or `failJobs` fails it. The child's handler returns the `outputSchema` input and the parent receives its output; both sides validate it. Without an `outputSchema`, `output` is `undefined`. Return values must be JSON, like step results, and TypeScript rejects an `outputSchema` whose input is not.
- **Results are checkpointed.** A wait, including its failures, is a step: retrying the parent does not run its children again, and rethrowing `result.error` fails the parent permanently because `ChildJobFailedError` is a `NonRetriableError`. Retries belong to the child's `maxAttempts`. To start fresh children, use a new wait ID.
- **Timeout.** `timeout` counts from the first time the wait enqueued its children. The parent wakes at the deadline, and the wait throws `WaitTimeoutError`, also non-retriable, if any child is unfinished. The children keep running; their results are dropped. A caught timeout is checkpointed too, so a replay throws it again.
- **Attempts, lanes and timeouts.** Ending a run at a wait does not spend an attempt, so a `maxAttempts: 1` parent can wait. A waiting parent does not hold its serial lane, so children in the same lane run, and later jobs in that lane can run before it resumes. A queue `timeout` covers one run; waiting time does not count.
- **Several waits.** Sequential waits each end the run once. Parallel waits (`Promise.all`) enqueue all their children in the same run; the job resumes after each one finishes and replays the rest. A child can wait on its own children.
- **Continuations.** A finished wait is a checkpoint, so `ctx.continue()` carries it like a step. A run cannot continue while it waits; `ctx.continue()` after a caught wait rejection is refused. A child that continues reports from its continuation.
- **Lost children.** Worker maintenance sweeps for children that ended without reporting: released by crash recovery on their last attempt, failed by `failJobs`, deleted, or completed by a worker of an older version. Those waits fail and their parents wake. The sweep also deletes the wait rows of parents that no longer exist.
- **Deduplicated children.** A child returned by its idempotency key is waited on as that existing job. If that job already finished, or is already running, it cannot report a result, and the sweep fails the wait once it ends. A `jobKey` that replaces a pending job is fine, but re-adding the key of a child that is already waited on replaces its payload, with the same effect.
- **Visibility.** `getJob(parentId)` reports `state: 'waiting'` with the child ids in `waitingOn`; `listJobs` and `getJobStats` count it as pending with a `runAt` at its deadline, or year 9999. `onJobFinished` reports a run that ended at a wait as `status: 'success'` with `waiting: true`.
- **Graphile logs.** The job keeps its row because the run ends through Graphile's failure path, so Graphile logs `Failed task … with error 'Waiting for the child jobs of "<id>"; not a failure'` and stores that message as the job's `last_error`. A parent resumes as soon as its last child finishes, except when that child finishes in the instant before Graphile releases the parent; then it resumes after Graphile's retry backoff, or at the next sweep, whichever is first.
- **Setup.** `migrate()` creates `bgw_wait_groups` and `bgw_waits` in the Graphile schema; a wait without them fails with an error asking you to run it. Worker roles need `SELECT`, `INSERT`, `UPDATE` and `DELETE` on both; roles calling `getJob` need `SELECT`. No worker option is needed, but upgrade every worker that runs child queues before using waits: older workers complete children without reporting.

### Porting from Trigger.dev `triggerAndWait`

```ts
// Trigger.dev
const result = await fetchAccountTask.triggerAndWait({ accountId })
if (!result.ok) throw result.error
const results = await fetchAccountTask.batchTriggerAndWait(ids.map((accountId) => ({ payload: { accountId } })))

// better-graphile-worker, inside processFn
const result = await ctx.step.triggerAndWait('fetch-v1', fetchAccount, { accountId })
if (!result.ok) throw result.error
const results = await ctx.step.batchTriggerAndWait('fetch-all-v1', fetchAccount, ids.map((accountId) => ({ accountId })))
```

- Give each wait a stable ID, and move side effects before it into `ctx.step.run`: Trigger.dev checkpoints the process, this library replays the handler.
- Declare `outputSchema` on the child queue to type `output`; Trigger.dev infers it from the return type.
- Trigger.dev triggers new children when the parent retries. Here a wait's results are final for that wait ID, and `ChildJobFailedError` does not retry. To retry the parent with fresh children, throw a retriable error such as `new Error('fetch failed', { cause: result.error })` and include `ctx.attempt` in the wait ID.
- Long child retries, such as `RetryAtError` schedules of hours to days, cost the parent nothing while it waits. Use `timeout` to bound the wait.
- Test handlers that wait with `createTestHarness`, which runs the children inline.

## Progress

`ctx.progress` stores one JSON value on the running job, such as a phase, counts or a retry budget. Other processes read it by job id, for example an admin endpoint that polls. An optional `progressSchema` types and validates it; without one, any JSON value is accepted.

```ts
const importOrders = defineQueue({
  name: 'importOrders',
  inputSchema: z.object({ shopId: z.string() }),
  progressSchema: z.object({ phase: z.enum(['fetch', 'write']), done: z.number(), retriesLeft: z.number() }),
  processFn: async ({ shopId }, ctx) => {
    const retriesLeft = ctx.progress.get()?.retriesLeft ?? 3 // survives retries
    await ctx.progress.set({ phase: 'fetch', done: 0, retriesLeft })
    const orders = await fetchOrders(shopId)
    for (const [index, order] of orders.entries()) {
      await saveOrder(order)
      await ctx.progress.set({ phase: 'write', done: index + 1, retriesLeft })
    }
  }
})

// API or admin process, with the worker or a job client:
const job = await producer.getJobProgress('importOrders', jobId)
// null: no such job. job.progress: undefined until the job sets it.
```

- `set` validates the value, makes it visible to `get()` at once and schedules a write. The first value is written immediately; later values within one second coalesce into a single trailing write, so a tight loop costs at most about one `UPDATE` per second. `await ctx.progress.flush()` writes now. A failed write rejects the next `set` or `flush`, then is retried.
- Progress is stored in the job's row next to step checkpoints, and writes require the worker's current lock. A stale worker cannot overwrite it.
- When an attempt fails, its latest value is written before Graphile schedules the retry, so the next attempt's `get()` returns it. `ctx.continue()` hands the latest value to the continuation.
- Graphile deletes a job when it succeeds, and its progress with it: `getJobProgress` then returns `null`. Record final results in your own tables. A continuation has a new job id, so a reader holding the old id also gets `null`. With [`jobOutcomes`](#looking-up-a-job-after-it-finishes) enabled, `getJob(id)` tells the two apart and gives the continuation's id in `continuedTo`.
- The `progressSchema` output must be JSON; encode dates as strings. Readers get the stored value without parsing it again, so a value written under an older schema is returned as it was stored. Change the shape compatibly, or version it.
- `getJobProgress` takes the queue name so the result is typed, and returns `null` for a job of a different queue. A cron-init `initFn` has untyped progress that it can only use itself.

## Upgrading from 2.x

3.0 keeps the wire format, so producers and workers can be upgraded in any order without draining queues. What changes:

1. **`process` is gone.** Give each group of queues a `runner` and use `createBetterWorkerPool` with one runner per former instance. `createBetterWorker({ queues, process: ['exportRun'], concurrency: 2 })` becomes a `runners: { exports: { concurrency: 2 } }` entry and `runner: 'exports'` on `exportRun`.
2. **Defaults:**
   - `defaultTimeout` is 3 h 50 min. Set `timeout` on a queue whose attempts run longer, or `defaultTimeout: false` for the old unlimited behaviour.
   - `shutdownGrace` is 25 seconds, so `stop()` fails and unlocks jobs still running after it. Set it to your drain window minus a margin, or `false` for the old behaviour.
   - Plain cron queues are serial. Add `serial: false` to a cron queue whose ticks must overlap.
   - `pollInterval` is 1 second, since a lane's next job no longer waits for the poll. Set it lower only if delayed jobs or retries must start sooner.
3. **Prefetch and lanes.** `prefetch` on a runner whose queues use lanes runs several jobs of one lane at once, a Graphile limitation that 2.x had too. Set `prefetch: 0` on such runners; the start-up warning `worker.prefetch.lanes` names their queues.
4. **Renames and removals:**
   - The free `enqueueInTransaction(tx, prepared)` from `better-graphile-worker/prisma` is `runPreparedJob(tx, prepared)`. `worker.enqueueInTransaction(tx, job)` is unchanged.
   - `PrismaRawClient` is gone; use `RawQueryClient`.
   - `createJobClient` and its types come from `better-graphile-worker/client` only.
   - `ListedJob.queueName`, `CompletedJob.queueName` and `JobCountRow.taskIdentifier` are gone; use `queue`. `mergeJobStats` (advanced) takes rows with `queue`.
   - `EnqueueAdapter.addJob` (advanced) resolves to `{ id }`; it no longer sends the job row back.
   - `UniqueQueueNames<T>` is now the tuple with error messages in place of bad entries.

Upgrading from 1.x: see the [2.0 migration notes](docs/migrations/2.0.md).

## Types

`QueueName`, `QueueInput`, `QueuePayload`, `InputsOf` and `PayloadsOf` preserve names and input/output inference. An unknown queue resolves to `never`. Enqueue calls correlate names with payloads; uncorrelated unions fail compilation. `TasksOf` requires current payload envelopes around producer input, before transforms. Worker and harness constructors check schema/handler agreement even for manually constructed inline definitions. `DerivedJobOptions`, `ContinueOptions`, `PreparedJob`, `PrepareJobFn` and `PrepareJobsFn` type the long-running-job APIs. Instance methods need no global augmentation. Augment `GraphileWorker.Tasks` only when using Graphile's raw typed API.

Low-level builders, SQL adapters and payload helpers are available exclusively from `better-graphile-worker/advanced`. Application code should use instance methods. The package root exports constructors, contract helpers, public types and errors.

Custom adapters must implement `EnqueueAdapter.addIdempotentJobs(specs)` to accept `idempotencyKey`; without it, keyed enqueues are rejected. Custom `EnqueueAdapter.addJobs(specs, jobKeyPreserveRunAt?)` implementations must return jobs in input order and honor the optional preserve-run-at flag to support derived keyed batches. Existing one-argument adapters remain type-compatible, but need to handle that flag before using `preserve_run_at`. The built-in adapter matches unkeyed rows by content, so it rejects unkeyed specs that are identical except for `identifier` or `queueName`; enqueue those separately.

## Development

See [development](docs/operations/development.md) and [releasing](docs/operations/releasing.md).
