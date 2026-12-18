import { afterAll, beforeAll, describe, expect, spyOn, test } from 'bun:test'
import type { Job, JobHelpers, TaskSpec } from 'graphile-worker'
import { Pool } from 'pg'
import { z } from 'zod'
import { getQueueDefinitions } from './admin.js'
import type { EnqueueAdapter } from './client.js'
import { createCompletedJobsStore } from './completed-jobs-store.js'
import {
	createBetterWorker,
	DEFAULT_GRAPHILE_WORKER_SCHEMA
} from './create-better-worker.js'
import { bindCreateJob } from './create-job.js'
import { defineQueues } from './define-queues.js'
import type { JobLogger } from './hooks.js'
import { injectTraceContext } from './payload.js'
import { defineQueue, type QueueHandlers } from './queue.js'
import { normalizeWorkerQueues } from './registry.js'
import { createTestHarness } from './testing.js'
import {
	buildTaskList,
	logRegisteredQueues,
	type TaskListRuntime
} from './worker.js'

const silentLogger: JobLogger = {
	debug() {},
	info() {},
	warn() {},
	error() {}
}

type RecordedSpec = {
	identifier: string
	payload: unknown
	runAt?: TaskSpec['runAt']
}

function recorder() {
	const specs: RecordedSpec[] = []
	const enqueue: EnqueueAdapter = {
		addJob: async (identifier, payload, spec) => {
			specs.push({ identifier, payload, runAt: spec?.runAt })
			return { id: String(specs.length) }
		},
		addJobs: async (batch) => {
			for (const item of batch)
				specs.push({
					identifier: item.identifier,
					payload: item.payload,
					runAt: item.runAt
				})
			return batch.map(
				(_, index) => ({ id: String(index + 1) }) as unknown as Job
			)
		},
		addIdempotentJobs: async (batch) => {
			for (const item of batch)
				specs.push({
					identifier: item.identifier,
					payload: item.payload,
					runAt: item.runAt
				})
			return batch.map((_, index) => ({
				id: String(index + 1),
				deduplicated: false
			}))
		}
	}
	return { specs, enqueue }
}

function fakeHelpers(taskIdentifier: string): JobHelpers {
	return {
		job: {
			id: '1',
			locked_by: 'test-worker',
			attempts: 1,
			max_attempts: 4,
			task_identifier: taskIdentifier,
			created_at: new Date(),
			run_at: new Date()
		},
		withPgClient: async (fn: (client: unknown) => Promise<unknown>) =>
			fn({ query: async () => ({ rowCount: 1, rows: [{ owned: 1 }] }) }),
		abortSignal: new AbortController().signal
	} as unknown as JobHelpers
}

describe('spread', () => {
	const plain = defineQueue({
		name: 'plain',
		inputSchema: z.string(),
		processFn: () => {}
	})
	const derived = defineQueue({
		name: 'derived',
		inputSchema: z.object({
			id: z.string(),
			extraDelay: z.boolean().optional()
		}),
		deriveJobOptions: ({ id, extraDelay }) => ({
			jobKey: `sync:${id}`,
			...(extraDelay ? { delay: '1m' as const } : {})
		}),
		processFn: () => {}
	})

	test('createJobs distributes runAt across stratified slots, including a single item', async () => {
		const random = spyOn(Math, 'random').mockReturnValue(0.5)
		try {
			const { specs, enqueue } = recorder()
			const producer = bindCreateJob({ queues: [plain] as const, enqueue })
			const start = new Date('2026-01-01T00:00:00.000Z')

			await producer.createJobs('plain', ['a', 'b', 'c', 'd'], {
				runAt: start,
				spread: '4m'
			})
			await producer.createJobs('plain', ['only'], {
				runAt: start,
				spread: '10m'
			})

			expect(
				specs.map((spec) => (spec.runAt as Date).getTime() - start.getTime())
			).toEqual([30_000, 90_000, 150_000, 210_000, 300_000])
		} finally {
			random.mockRestore()
		}
	})

	test('createJobs places each item inside its stratified bucket relative to now', async () => {
		const { specs, enqueue } = recorder()
		const producer = bindCreateJob({ queues: [plain] as const, enqueue })
		const spreadMs = 10 * 60_000
		const count = 10
		const slotMs = spreadMs / count

		const before = Date.now()
		await producer.createJobs(
			'plain',
			Array.from({ length: count }, (_, i) => `item-${i}`),
			{ spread: '10m' }
		)
		const after = Date.now()

		expect(specs).toHaveLength(count)
		for (let i = 0; i < count; i++) {
			const ts = (specs[i]!.runAt as Date).getTime()
			expect(ts).toBeGreaterThanOrEqual(before + Math.floor(i * slotMs))
			expect(ts).toBeLessThanOrEqual(after + Math.floor((i + 1) * slotMs))
		}
	})

	test('spread composes with batch delay and derived per-item delay', async () => {
		const random = spyOn(Math, 'random').mockReturnValue(0.5)
		try {
			const { specs, enqueue } = recorder()
			const producer = bindCreateJob({
				queues: [plain, derived] as const,
				enqueue
			})

			const beforeDelay = Date.now()
			await producer.createJobs('plain', ['a', 'b'], {
				delay: '5m',
				spread: '2m'
			})
			const afterDelay = Date.now()
			const firstDelay = (specs[0]!.runAt as Date).getTime()
			const secondDelay = (specs[1]!.runAt as Date).getTime()
			expect(firstDelay).toBeGreaterThanOrEqual(beforeDelay + 330_000)
			expect(firstDelay).toBeLessThanOrEqual(afterDelay + 330_000)
			expect(secondDelay - firstDelay).toBe(60_000)

			specs.length = 0
			const beforeDerived = Date.now()
			await producer.createJobs(
				'derived',
				[{ id: '1' }, { id: '2', extraDelay: true }],
				{ spread: '2m' }
			)
			const afterDerived = Date.now()
			const firstDerived = (specs[0]!.runAt as Date).getTime()
			const secondDerived = (specs[1]!.runAt as Date).getTime()
			expect(firstDerived).toBeGreaterThanOrEqual(beforeDerived + 30_000)
			expect(firstDerived).toBeLessThanOrEqual(afterDerived + 30_000)
			// Second slot (+90s) plus derived 1m delay (+60s) = +150s.
			expect(secondDerived).toBeGreaterThanOrEqual(beforeDerived + 150_000)
			expect(secondDerived).toBeLessThanOrEqual(afterDerived + 150_000)
		} finally {
			random.mockRestore()
		}
	})

	test('prepareJobs embeds spread run_at timestamps and empty batches still validate spread', async () => {
		const random = spyOn(Math, 'random').mockReturnValue(0.25)
		try {
			const { enqueue } = recorder()
			const producer = bindCreateJob({ queues: [plain] as const, enqueue })
			const start = new Date('2026-06-01T00:00:00.000Z')
			const prepared = await producer.prepareJobs('plain', ['a', 'b'], {
				runAt: start,
				spread: '2m'
			})
			const serialized = JSON.parse(String(prepared.values[0])) as Array<{
				run_at?: string
			}>
			expect(serialized.map((spec) => spec.run_at)).toEqual([
				new Date(start.getTime() + 15_000).toISOString(),
				new Date(start.getTime() + 75_000).toISOString()
			])

			await expect(
				producer.createJobs('plain', [], { spread: 'bad' as '1m' })
			).rejects.toThrow(RangeError)
			await expect(
				producer.prepareJobs('plain', [], { spread: 0 })
			).rejects.toThrow(RangeError)
		} finally {
			random.mockRestore()
		}
	})

	test('rejects spread on non-cron-init queues and invalid durations at construction', () => {
		const { enqueue } = recorder()
		const regularWithSpread = {
			name: 'regularBad',
			inputSchema: z.string(),
			spread: '5m' as const,
			processFn: () => {}
		}
		const cronWithSpread = {
			name: 'cronBad',
			cron: '0 * * * *',
			spread: '5m' as const,
			processFn: () => {}
		}
		const badDuration = defineQueue({
			name: 'badDuration',
			cron: '0 * * * *',
			inputSchema: z.string(),
			spread: '0s',
			initFn: () => [],
			processFn: () => {}
		})

		expect(() => normalizeWorkerQueues([regularWithSpread as never])).toThrow(
			'spread requires a cron schedule and inputSchema for "regularBad"'
		)
		expect(() =>
			bindCreateJob({ queues: [regularWithSpread as never], enqueue })
		).toThrow(
			'spread requires a cron schedule and inputSchema for "regularBad"'
		)
		expect(() => normalizeWorkerQueues([cronWithSpread as never])).toThrow(
			'spread requires a cron schedule and inputSchema for "cronBad"'
		)
		expect(() =>
			bindCreateJob({ queues: [cronWithSpread as never], enqueue })
		).toThrow('spread requires a cron schedule and inputSchema for "cronBad"')
		expect(() => normalizeWorkerQueues([badDuration])).toThrow(RangeError)
		expect(() => bindCreateJob({ queues: [badDuration], enqueue })).toThrow(
			RangeError
		)
	})

	test('cron-init fan-out applies spread for inline and contract queues; direct createJob does not', async () => {
		const random = spyOn(Math, 'random').mockReturnValue(0.5)
		try {
			const inlineSync = defineQueue({
				name: 'inlineSync',
				cron: '0 * * * *',
				spread: '20m',
				inputSchema: z.object({ id: z.string() }),
				initFn: () => [{ id: '1' }, { id: '2' }],
				processFn: () => {}
			})
			const contractSync = defineQueue({
				name: 'contractSync',
				cron: '0 * * * *',
				spread: 120_000,
				inputSchema: z.object({ id: z.string() })
			})
			const contractHandlers: QueueHandlers<readonly [typeof contractSync]> = {
				contractSync: {
					initFn: () => [{ id: 'x' }, { id: 'y' }],
					processFn: () => {}
				}
			}

			for (const [queues, handlers, expectedSpreadMs] of [
				[[inlineSync] as const, undefined, 20 * 60_000],
				[[contractSync] as const, contractHandlers, 120_000]
			] as const) {
				const { specs, enqueue } = recorder()
				const producer = bindCreateJob({ queues, enqueue })
				const runtime: TaskListRuntime = {
					hooks: { createLogger: () => silentLogger },
					completedJobs: createCompletedJobsStore(),
					createJob: producer.enqueueOne,
					createJobs: producer.enqueueMany,
					logger: silentLogger,
					schema: DEFAULT_GRAPHILE_WORKER_SCHEMA
				}
				const tasks = buildTaskList(
					normalizeWorkerQueues(queues, handlers as never),
					runtime
				)
				const name = queues[0].name
				const before = Date.now()
				await tasks[`${name}_cron-init`]!(
					injectTraceContext(undefined, null),
					fakeHelpers(`${name}_cron-init`)
				)
				const after = Date.now()

				expect(specs).toHaveLength(2)
				const first = (specs[0]!.runAt as Date).getTime()
				const second = (specs[1]!.runAt as Date).getTime()
				const quarter = expectedSpreadMs / 4
				expect(first).toBeGreaterThanOrEqual(before + quarter)
				expect(first).toBeLessThanOrEqual(after + quarter)
				expect(second - first).toBe(expectedSpreadMs / 2)

				// Manual single-item enqueue runs immediately without spread.
				specs.length = 0
				await producer.enqueueOne(name, { id: 'manual' })
				expect(specs[0]!.runAt).toBeUndefined()
			}
		} finally {
			random.mockRestore()
		}
	})

	test('getQueueDefinitions and logRegisteredQueues report spread', () => {
		const synced = defineQueue({
			name: 'syncIntegrations',
			cron: '0 * * * *',
			spread: '45m',
			inputSchema: z.string(),
			initFn: () => [],
			processFn: () => {}
		})
		const numeric = defineQueue({
			name: 'numericSpread',
			cron: '*/10 * * * *',
			spread: 30_000,
			inputSchema: z.string(),
			initFn: () => [],
			processFn: () => {}
		})
		const unspread = defineQueue({
			name: 'immediate',
			cron: '0 * * * *',
			inputSchema: z.string(),
			initFn: () => [],
			processFn: () => {}
		})

		const defs = getQueueDefinitions([synced, numeric, unspread])
		expect(defs.map(({ name, spread }) => [name, spread])).toEqual([
			['syncIntegrations', 45 * 60_000],
			['numericSpread', 30_000],
			['immediate', null]
		])

		const lines: string[] = []
		logRegisteredQueues(
			[synced, numeric, unspread],
			{
				debug() {},
				warn() {},
				error() {},
				info: (line) => void lines.push(line)
			},
			60_000
		)
		expect(lines).toEqual([
			'Registered queues:',
			'  - syncIntegrations_cron-init (cron-init: 0 * * * *, spread 45m, timeout 1m)',
			'  - syncIntegrations (processor, timeout 1m)',
			'  - numericSpread_cron-init (cron-init: */10 * * * *, spread 30s, timeout 1m)',
			'  - numericSpread (processor, timeout 1m)',
			'  - immediate_cron-init (cron-init: 0 * * * *, timeout 1m)',
			'  - immediate (processor, timeout 1m)'
		])
	})

	test('test harness records spread runAt timestamps while still draining immediately', async () => {
		const random = spyOn(Math, 'random').mockReturnValue(0.5)
		try {
			const processed: string[] = []
			const sync = defineQueue({
				name: 'sync',
				cron: '0 * * * *',
				spread: '4m',
				inputSchema: z.object({ id: z.string() }),
				initFn: () => [{ id: 'a' }, { id: 'b' }],
				processFn: ({ id }) => {
					processed.push(id)
				}
			})
			const harness = createTestHarness([sync])
			const before = Date.now()
			await harness.triggerCron('sync')
			expect(await harness.drain()).toBe(3)
			const after = Date.now()

			expect(processed).toEqual(['a', 'b'])
			const children = harness.enqueued.filter((job) => job.queue === 'sync')
			expect(children).toHaveLength(2)
			const firstRunAt = children[0]?.options?.runAt
			const secondRunAt = children[1]?.options?.runAt
			expect(firstRunAt).toBeInstanceOf(Date)
			expect(secondRunAt).toBeInstanceOf(Date)
			const first = (firstRunAt as Date).getTime()
			const second = (secondRunAt as Date).getTime()
			expect(first).toBeGreaterThanOrEqual(before + 60_000)
			expect(first).toBeLessThanOrEqual(after + 60_000)
			expect(second - first).toBe(120_000)
		} finally {
			random.mockRestore()
		}
	})
})

const enabled = Boolean(process.env.DATABASE_URL)
const schema = `BGW_spread_${process.pid}`

describe.skipIf(!enabled)('spread in PostgreSQL', () => {
	const pool = new Pool({ connectionString: process.env.DATABASE_URL, max: 10 })
	pool.on('error', () => {})
	const processed: string[] = []
	const queues = defineQueues([
		defineQueue({
			name: 'fanoutSpread',
			cron: '0 0 1 1 *',
			spread: '10m',
			inputSchema: z.object({ id: z.string() }),
			initFn: () => [{ id: 'a' }, { id: 'b' }, { id: 'c' }, { id: 'd' }],
			processFn: ({ id }) => {
				processed.push(id)
			}
		}),
		defineQueue({
			name: 'keyedSpread',
			inputSchema: z.object({ id: z.string() }),
			deriveJobOptions: ({ id }) => ({ jobKey: `keyed:${id}` }),
			processFn: () => {}
		}),
		defineQueue({
			name: 'idempotentSpread',
			inputSchema: z.object({ id: z.string() }),
			deriveJobOptions: ({ id }) => ({
				idempotencyKey: `idem:${id}`,
				idempotencyTtl: '1h'
			}),
			processFn: () => {}
		})
	])
	const worker = createBetterWorker({
		pgPool: pool,
		schema,
		queues,
		hooks: { createLogger: () => silentLogger }
	})

	beforeAll(async () => {
		await pool.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`)
		await worker.migrate()
	})
	afterAll(async () => {
		await worker.stop()
		await pool.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`)
		await pool.end()
	})

	async function runAtsForIds(ids: readonly string[]) {
		const { rows } = await pool.query<{ id: string; run_at: Date }>(
			`SELECT id::text AS id, run_at FROM "${schema}".jobs WHERE id = ANY($1::bigint[])`,
			[ids]
		)
		const byId = new Map(rows.map((row) => [row.id, row.run_at]))
		return ids.map((id) => byId.get(id)!)
	}

	test('cron-init fan-out persists spread run_at values while manual createJob runs immediately', async () => {
		const random = spyOn(Math, 'random').mockReturnValue(0.5)
		try {
			processed.length = 0
			const before = Date.now()
			await worker.triggerCron('fanoutSpread')
			await worker.runOnce()
			const after = Date.now()

			// The fanned-out jobs are deferred in the future, so runOnce ran only initFn.
			expect(processed).toEqual([])
			const listed = await worker.listJobs({
				queue: 'fanoutSpread',
				includePayload: true
			})
			expect(listed).toHaveLength(4)
			const byPayload = new Map(
				listed.map((job) => [
					(job.payload as { id: string }).id,
					new Date(job.runAt).getTime()
				])
			)
			const times = ['a', 'b', 'c', 'd'].map((id) => byPayload.get(id)!)
			// Four 2.5m (150s) buckets at midpoint 0.5 -> +75s, +225s, +375s, +525s.
			for (let i = 0; i < 4; i++) {
				const expected = (i + 0.5) * 150_000
				expect(times[i]!).toBeGreaterThanOrEqual(before + expected - 50)
				expect(times[i]!).toBeLessThanOrEqual(after + expected + 50)
			}

			// A direct createJob on the same queue has no spread and executes immediately.
			await worker.createJob('fanoutSpread', { id: 'manual' })
			await worker.runOnce()
			expect(processed).toEqual(['manual'])
		} finally {
			random.mockRestore()
		}
	})

	test('createJobs and prepareJobs persist spread run_at in input order across unkeyed, keyed and idempotent batches', async () => {
		const random = spyOn(Math, 'random').mockReturnValue(0.5)
		try {
			const start = new Date(Date.now() + 60 * 60_000)

			const unkeyedIds = await worker.createJobs(
				'fanoutSpread',
				[{ id: 'u1' }, { id: 'u2' }, { id: 'u3' }],
				{ runAt: start, spread: '3m' }
			)
			expect(
				(await runAtsForIds(unkeyedIds)).map(
					(date) => date.getTime() - start.getTime()
				)
			).toEqual([30_000, 90_000, 150_000])

			const keyedIds = await worker.createJobs(
				'keyedSpread',
				[{ id: 'k1' }, { id: 'k2' }],
				{ runAt: start, spread: '2m' }
			)
			expect(
				(await runAtsForIds(keyedIds)).map(
					(date) => date.getTime() - start.getTime()
				)
			).toEqual([30_000, 90_000])

			const idemIds = await worker.createJobs(
				'idempotentSpread',
				[{ id: 'i1' }, { id: 'i2' }],
				{ runAt: start, spread: '2m' }
			)
			expect(
				(await runAtsForIds(idemIds)).map(
					(date) => date.getTime() - start.getTime()
				)
			).toEqual([30_000, 90_000])

			const prepared = await worker.prepareJobs(
				'fanoutSpread',
				[{ id: 'p1' }, { id: 'p2' }],
				{ runAt: start, spread: '2m' }
			)
			const { rows } = await pool.query<{ id: string }>(
				prepared.text,
				prepared.values
			)
			const preparedIds = rows.map((row) => row.id)
			expect(
				(await runAtsForIds(preparedIds)).map(
					(date) => date.getTime() - start.getTime()
				)
			).toEqual([30_000, 90_000])
		} finally {
			random.mockRestore()
		}
	})
})
