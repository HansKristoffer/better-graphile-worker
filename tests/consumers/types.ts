import { z } from 'zod'
import { Pool } from 'pg'
import * as otel from '@opentelemetry/api'
import {
	createBetterWorker,
	createBetterWorkerPool,
	pgPoolSize,
	defineQueue,
	defineQueues,
	isRegularQueue,
	isCronQueue,
	isCronInitQueue,
	hasInputSchema,
	type QueueInput,
	type InputsOf,
	type PayloadsOf,
	type TasksOf,
	type QueueContract,
	type UniqueQueueNames
} from 'better-graphile-worker'
import { createJobClient } from 'better-graphile-worker/client'
import { createTestHarness } from 'better-graphile-worker/testing'
import { createCli } from 'better-graphile-worker/cli'
import {
	runPreparedJob,
	type RawQueryClient,
	type TransactionClient
} from 'better-graphile-worker/prisma'

const pool = new Pool()
const contracts = defineQueues([
	defineQueue({ name: 'email', inputSchema: z.object({ to: z.string() }) }),
	defineQueue({
		name: 'count',
		inputSchema: z.string().transform((value) => value.length)
	}),
	defineQueue({ name: 'default', inputSchema: z.string().default('fallback') }),
	defineQueue({ name: 'tick', cron: '* * * * *' }),
	defineQueue({ name: 'gather', cron: '* * * * *', inputSchema: z.number() })
])
const client = createJobClient({
	pgPool: pool,
	queues: contracts,
	otel: { api: otel }
})
client.createJob('email', { to: 'person' })
client.jobs.count('hello')
client.jobs.default()
client.createJob('tick')
client.createJobs('email', [{ to: 'person' }] as const)
client.createJobs('count', ['hello'] as const)
// @ts-expect-error Invalid name
client.createJob('missing', {})
// @ts-expect-error Input required
client.jobs.email()
// @ts-expect-error Producer accepts pre-transform strings
client.createJob('count', 2)
// @ts-expect-error Name and payload must be correlated
client.createJob('email', 'hello')
// @ts-expect-error Batch does not support shared keys
client.createJobs('email', [{ to: 'person' }], { jobKey: 'shared' })
// @ts-expect-error Batch does not support replacement mode
client.createJobs('count', ['hello'], { jobKeyMode: 'replace' })
// @ts-expect-error Cron has no batch inputs
client.createJobs('tick', [undefined])
client.jobs.count('hello', { idempotencyKey: 'once', idempotencyTtl: '2h' })
client.createJobs('count', ['hello'], { idempotencyTtl: 60_000 })
// @ts-expect-error Durations need a unit
client.createJob('count', 'hello', { idempotencyTtl: '2 hours' })
// @ts-expect-error Batch items derive their own idempotency keys
client.createJobs('count', ['hello'], { idempotencyKey: 'shared' })
declare const name: 'email' | 'count'
declare const payload: { to: string } | string
// @ts-expect-error Uncorrelated unions are unsafe
client.createJob(name, payload)

type Equal<A, B> =
	(<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
		? true
		: false
type Assert<T extends true> = T
export type Missing = Assert<
	Equal<QueueInput<'missing', typeof contracts>, never>
>
export type Union = Assert<
	Equal<
		QueueInput<'email' | 'count', typeof contracts>,
		{ to: string } | string
	>
>
export type Input = Assert<Equal<InputsOf<typeof contracts>['count'], string>>
export type Output = Assert<
	Equal<PayloadsOf<typeof contracts>['count'], number>
>
const raw: TasksOf<typeof contracts>['count'] = {
	__bgw: 2,
	payload: 'wire input'
}
void raw
// @ts-expect-error Raw Graphile tasks also use pre-transform input
const invalidRaw: TasksOf<typeof contracts>['count'] = { __bgw: 2, payload: 2 }
void invalidRaw
const firstA = defineQueue({ name: 'a', inputSchema: z.string() })
const secondA = defineQueue({ name: 'a', inputSchema: z.number() })
// @ts-expect-error Duplicates rejected at definition time
defineQueues([firstA, secondA])

const worker = createBetterWorker({
	pgPool: pool,
	queues: contracts,
	handlers: {
		email: async (input, ctx) => {
			const queue: 'email' = ctx.queue
			void queue
			await ctx.createJob('count', input.to)
			// @ts-expect-error Context knows the registry
			await ctx.createJob('missing', input)
			// @ts-expect-error Context preserves payload correlation
			await ctx.createJob('email', 1)
			await ctx.step.run('json', () => ({ id: input.to }))
			await ctx.step.run('void', () => undefined)
			// @ts-expect-error Dates require a codec
			await ctx.step.run('date', () => new Date())
			// @ts-expect-error Nested undefined cannot be persisted faithfully
			await ctx.step.run('undefined', () => ({ value: undefined }))
			await ctx.step.run('date-v1', () => new Date(), {
				encode: (date) => date.toISOString(),
				decode: (wire) => new Date(z.string().parse(wire))
			})
		},
		count: async (input, ctx) => {
			const length: number = input
			void length
			await ctx.createJobs('count', ['next'] as const)
		},
		default: async (input) => {
			const value: string = input
			void value
		},
		tick: async (input) => {
			const value: undefined = input
			void value
		},
		gather: {
			initFn: async (ctx) => {
				const name: 'gather_cron-init' = ctx.queue
				void name
				return [1, 2] as const
			},
			processFn: async (input) => {
				const value: number = input
				void value
			}
		}
	}
})
worker.triggerCron('gather')
// @ts-expect-error Trigger restricted to cron names
worker.triggerCron('email')
createCli(worker)
// @ts-expect-error Handler-free contracts require handlers
createBetterWorker({ pgPool: pool, queues: contracts })
createBetterWorker({
	pgPool: pool,
	queues: [contracts[4]],
	// @ts-expect-error Cron-init initializer required
	handlers: { gather: async () => {} }
})

const harness = createTestHarness(contracts, {
	email: async (_input, ctx) => {
		await ctx.createJob('count', 'text')
	},
	count: async () => {},
	default: async () => {},
	tick: async () => {},
	gather: { initFn: async () => [1], processFn: async () => {} }
})
harness.process('count', 'text')
const gathered: Promise<readonly number[]> = harness.init('gather')
void gathered
// @ts-expect-error Only cron-init queues have initializers
harness.init('email')
// @ts-expect-error Process payloads remain correlated
harness.process('email', 1)

function genericProducer<const T extends readonly QueueContract[]>(queues: T) {
	return createJobClient({ pgPool: pool, queues })
}
genericProducer(contracts).jobs.count('text')

// @ts-expect-error Named enqueue functions are immutable
client.jobs.email = async () => null

// Literal registry checks still leave dynamic names to runtime validation.
const reserved = defineQueue({ name: 'then', inputSchema: z.string() })
// @ts-expect-error Promise assimilation reserves "then".
defineQueues([reserved])
// @ts-expect-error Empty names are invalid.
defineQueues([defineQueue({ name: '', inputSchema: z.string() })])
const initTask = defineQueue({
	name: 'gather_cron-init',
	inputSchema: z.string()
})
// @ts-expect-error Generated tasks collide regardless of declaration order.
defineQueues([contracts[4], initTask])
// @ts-expect-error Generated tasks collide regardless of declaration order.
defineQueues([initTask, contracts[4]])
export type ReservedDiagnostic = Assert<
	Equal<
		UniqueQueueNames<readonly [typeof reserved]>[0],
		'Invalid queue name: "then"'
	>
>
export type CollisionDiagnostic = Assert<
	Equal<
		UniqueQueueNames<readonly [typeof initTask, (typeof contracts)[4]]>[0],
		'Duplicate queue name or task collision: gather_cron-init'
	>
>
declare const dynamicName: string
const dynamic = defineQueue({ name: dynamicName, inputSchema: z.string() })
defineQueues([dynamic, contracts[0]])
defineQueues([contracts[0], dynamic])
defineQueues([
	contracts[3],
	defineQueue({ name: 'tick_cron-init', inputSchema: z.string() })
])
// An unknown name must not hide a later known collision.
// @ts-expect-error Known generated-task collisions remain invalid.
defineQueues([dynamic, initTask, contracts[4]])

const syncSchema = z.string().transform((value) => value.length)
const syncContracts = defineQueues([
	defineQueue({ name: 'sync', inputSchema: syncSchema }),
	defineQueue({ name: 'cron', cron: '* * * * *' }),
	defineQueue({ name: 'init', cron: '* * * * *', inputSchema: syncSchema }),
	defineQueue({ name: 'asyncInit', cron: '* * * * *', inputSchema: syncSchema })
])
const syncHandlers = {
	sync: (payload, ctx) => {
		const length: number = payload
		const name: 'sync' = ctx.queue
		void [length, name]
	},
	cron: () => {},
	init: { initFn: () => ['text'] as const, processFn: () => {} },
	asyncInit: {
		initFn: async () => ['text'] as const,
		processFn: async () => {}
	}
} satisfies import('better-graphile-worker').QueueHandlers<typeof syncContracts>
createBetterWorker({
	pgPool: pool,
	queues: syncContracts,
	handlers: syncHandlers
})
const syncHarness = createTestHarness(syncContracts, syncHandlers)
syncHarness.process('sync', 'input')
const initialized: Promise<readonly string[]> = syncHarness.init('init')
void initialized
// @ts-expect-error Handler-free contracts require explicit handlers.
createTestHarness(syncContracts)
const invalidInitializer: import('better-graphile-worker').QueueHandlers<
	typeof syncContracts
> = {
	...syncHandlers,
	// @ts-expect-error Initializers return producer input, before transforms.
	init: { initFn: () => [1] as const, processFn: () => {} }
}
void invalidInitializer

declare const selected:
	| (typeof syncContracts)[0]
	| (typeof syncContracts)[1]
	| (typeof syncContracts)[2]
if (isRegularQueue(selected)) {
	const name: 'sync' = selected.name
	const length: number = selected.inputSchema.parse('text')
	type Exact = Assert<Equal<typeof selected, (typeof syncContracts)[0]>>
	const exact: Exact = true
	void [name, length, exact]
}
if (isCronQueue(selected)) {
	const name: 'cron' = selected.name
	type Exact = Assert<Equal<typeof selected, (typeof syncContracts)[1]>>
	const exact: Exact = true
	void [name, exact]
}
if (isCronInitQueue(selected)) {
	const name: 'init' = selected.name
	const length: number = selected.inputSchema.parse('text')
	type Exact = Assert<Equal<typeof selected, (typeof syncContracts)[2]>>
	const exact: Exact = true
	// @ts-expect-error Contract guards do not invent handler functions.
	selected.initFn
	void [name, length, exact]
}
declare const selectedContract: (typeof contracts)[1] | (typeof contracts)[3]
if (hasInputSchema(selectedContract)) {
	const name: 'count' = selectedContract.name
	const length: number = selectedContract.inputSchema.parse('text')
	type Exact = Assert<Equal<typeof selectedContract, (typeof contracts)[1]>>
	const exact: Exact = true
	void [name, length, exact]
}
// @ts-expect-error Raw Graphile producers must supply the current envelope.
const flatPayload: TasksOf<typeof contracts>['count'] = 'raw'
const oldEnvelope: TasksOf<typeof contracts>['count'] = {
	// @ts-expect-error The previous envelope version is unsupported.
	__bgw: 1,
	payload: 'text'
}
void [flatPayload, oldEnvelope]

import * as publicApi from 'better-graphile-worker'
import * as advanced from 'better-graphile-worker/advanced'
// @ts-expect-error Embedded queue handlers were removed.
publicApi.createQueue
// @ts-expect-error Global tracing mutation was removed.
publicApi.setOtelApi
// @ts-expect-error Internal adapters are available only from /advanced.
publicApi.bindCreateJob
// @ts-expect-error Internal worker builders are available only from /advanced.
publicApi.buildTaskList
// @ts-expect-error Internal SQL adapters are available only from /advanced.
publicApi.createWorkerClient
// @ts-expect-error Stable named functions require an explicit registry.
advanced.createJobsApi(client.createJob)
advanced.bindCreateJob({
	queues: contracts,
	// @ts-expect-error WorkerUtils binding was removed.
	getWorkerUtils: async () => worker.getWorkerUtils()
})
// @ts-expect-error Bounded completion history has an explicit name.
worker.getJobStats().then((rows) => rows[0]?.completed)
worker.getJobStats().then((rows) => rows[0]?.recentCompleted)

// Inline definitions infer handlers without a separate registry.
const inlineEmail = defineQueue({
	name: 'inlineEmail',
	inputSchema: z.object({ to: z.string() }),
	processFn: async (payload, ctx) => {
		const name: 'inlineEmail' = ctx.queue
		const address: string = payload.to
		void [name, address]
		await ctx.createJob(inlineCount, payload.to)
		await ctx.createJobs(inlineCount, ['next'] as const)
		await ctx.createJob(inlineTick)
		await ctx.createJob(inlineOptional)
		// @ts-expect-error Inline enqueue requires a queue reference, not a string.
		await ctx.createJob('inlineCount', payload.to)
		// @ts-expect-error Queue references require producer input before transforms.
		await ctx.createJob(inlineCount, 3)
		// @ts-expect-error Required producer input cannot be omitted.
		await ctx.createJob(inlineCount)
		// @ts-expect-error Batch inputs use producer input before transforms.
		await ctx.createJobs(inlineCount, [3] as const)
		// @ts-expect-error Schema-free cron queues cannot be batched.
		await ctx.createJobs(inlineTick, [undefined])
	}
})
const inlineCount = defineQueue({
	name: 'inlineCount',
	inputSchema: z.string().transform((value) => value.length),
	processFn: async (length, ctx) => {
		const count: number = length
		const name: 'inlineCount' = ctx.queue
		void [count, name]
		// Mutual references must not erase queue names or require annotations.
		await ctx.createJob(inlineEmail, { to: String(length) })
		// @ts-expect-error The mutual target still checks its own input.
		await ctx.createJob(inlineEmail, { to: length })
	}
})
const inlineTick = defineQueue({
	name: 'inlineTick',
	cron: '* * * * *',
	processFn: (payload) => {
		const value: undefined = payload
		void value
	}
})
const inlineOptional = defineQueue({
	name: 'inlineOptional',
	inputSchema: z.string().default('fallback'),
	processFn: (payload) => {
		const value: string = payload
		void value
	}
})
const inlineGather = defineQueue({
	name: 'inlineGather',
	cron: '* * * * *',
	inputSchema: z.string().transform((value) => value.length),
	initFn: (ctx) => {
		const name: 'inlineGather_cron-init' = ctx.queue
		void name
		return ['hello'] as const
	},
	processFn: (length) => {
		const value: number = length
		void value
	}
})
const inlineQueues = defineQueues([
	inlineEmail,
	inlineCount,
	inlineTick,
	inlineOptional,
	inlineGather
])
const inlineWorker = createBetterWorker({ pgPool: pool, queues: inlineQueues })
inlineWorker.createJob('inlineCount', 'hello')
inlineWorker.jobs.inlineEmail({ to: 'hello' })
// @ts-expect-error Instance methods also enforce pre-transform inputs.
inlineWorker.createJob('inlineCount', 3)
const inlineHarness = createTestHarness(inlineQueues)
inlineHarness.process('inlineEmail', { to: 'hello' })
const inlineInputs: Promise<readonly string[]> =
	inlineHarness.init('inlineGather')
void inlineInputs
createBetterWorker({
	pgPool: pool,
	queues: [inlineTick],
	// @ts-expect-error Inline definitions cannot also provide a handler registry.
	handlers: { inlineTick: () => {} }
})
// @ts-expect-error The harness also rejects competing handler registrations.
createTestHarness([inlineTick], { inlineTick: () => {} })
const missingInlineInit = {
	name: 'missingInit',
	cron: '* * * * *',
	inputSchema: z.string(),
	processFn: () => {}
}
// @ts-expect-error Inline cron-init requires an initializer.
defineQueue(missingInlineInit)
const badInlineInit = {
	name: 'badInit',
	cron: '* * * * *',
	inputSchema: z.string().transform((value) => value.length),
	initFn: () => [1],
	processFn: () => {}
}
// @ts-expect-error Inline initFn must return producer input, not transformed output.
defineQueue(badInlineInit)
const badRegularInit = {
	name: 'badRegularInit',
	inputSchema: z.string(),
	initFn: () => ['hello'],
	processFn: () => {}
}
// @ts-expect-error An initializer requires both cron and an input schema.
defineQueue(badRegularInit)
const badInlineHandler = {
	name: 'badHandler',
	inputSchema: z.string(),
	processFn: (payload: number) => {
		void payload
	}
}
// @ts-expect-error Handler annotations cannot widen the schema's payload.
defineQueue(badInlineHandler)

// Queue definitions expose readonly fields; payload types remain ordinary input/output types.
// @ts-expect-error Registered definitions cannot be reassigned accidentally.
inlineEmail.name = 'inlineEmail'
// @ts-expect-error A schema cannot be replaced after defining the queue.
inlineCount.inputSchema = z.string().transform((value) => value.length)
// @ts-expect-error Handler implementations belong to the definition.
inlineEmail.processFn = () => {}
// @ts-expect-error Initializers also belong to the definition.
inlineGather.initFn = () => ['other']
// @ts-expect-error Schedules are readonly definition fields.
inlineTick.cron = '* * * * *'
const configured = defineQueue({
	name: 'configured',
	cron: '* * * * *',
	cronOptions: { priority: 3 },
	processFn: () => {}
})
if (configured.cronOptions) {
	// @ts-expect-error Nested cron defaults cannot be changed accidentally.
	configured.cronOptions.priority = 4
}

// Captured jobs preserve producer input and narrow by the queue discriminator.
for (const job of inlineHarness.enqueued) {
	if (job.queue === 'inlineEmail') {
		const address: string = job.payload.to
		void address
		// @ts-expect-error The email payload has no count field.
		job.payload.count
	}
	if (job.queue === 'inlineCount') {
		const input: string = job.payload
		void input
		// @ts-expect-error Captured values are pre-transform input.
		const output: number = job.payload
		void output
	}
	if (job.queue === 'inlineTick') {
		const input: undefined = job.payload
		void input
	}
}
const exactContext = inlineHarness.context('inlineCount')
const exactQueue: 'inlineCount' = exactContext.queue
void exactQueue
inlineHarness.process('inlineEmail', { to: 'hello' }).then(({ ctx }) => {
	const name: 'inlineEmail' = ctx.queue
	void name
})
// @ts-expect-error Context overrides cannot change the selected queue's identity.
inlineHarness.context('inlineCount', { queue: 'inlineEmail' })
// @ts-expect-error Process overrides also preserve the returned literal queue.
inlineHarness.process('inlineEmail', { to: 'hello' }, { queue: 'inlineCount' })
inlineHarness.init('inlineGather', { queue: 'inlineGather_cron-init' })
// @ts-expect-error Initializer context names use the generated suffix.
inlineHarness.init('inlineGather', { queue: 'inlineGather' })
declare const processArgs:
	| ['inlineEmail', { to: string }]
	| ['inlineCount', string]
inlineHarness.process(...processArgs)
// @ts-expect-error Uncorrelated process arguments remain invalid.
inlineHarness.process(name, payload)

// A reference union is safe only when every possible target accepts the input.
declare const referenceContext: import('better-graphile-worker').InlineJobContext
declare const selectedReference: typeof inlineEmail | typeof inlineCount
declare const selectedInput: { to: string } | string
// @ts-expect-error The selected queue and input are independent unions.
referenceContext.createJob(selectedReference, selectedInput)
// @ts-expect-error A fixed input is also unsafe if one possible queue rejects it.
referenceContext.createJob(selectedReference, 'hello')
// @ts-expect-error Batch inputs must also work for every possible target.
referenceContext.createJobs(selectedReference, ['hello'])
if (selectedReference.name === 'inlineCount') {
	referenceContext.createJob(selectedReference, 'hello')
	referenceContext.createJobs(selectedReference, ['hello'])
}
const otherCount = defineQueue({
	name: 'otherCount',
	inputSchema: z.string(),
	processFn: () => {}
})
declare const compatibleReference: typeof inlineCount | typeof otherCount
referenceContext.createJob(compatibleReference, 'hello')
referenceContext.createJobs(compatibleReference, ['hello'] as const)
const unknownInput = defineQueue({
	name: 'unknownInput',
	inputSchema: z.unknown(),
	processFn: () => {}
})
declare const referenceWithUnknown: typeof unknownInput | typeof inlineEmail
referenceContext.createJob(referenceWithUnknown, { to: 'hello' })
// @ts-expect-error An unknown input must not erase the other target's requirements.
referenceContext.createJob(referenceWithUnknown, 'hello')
// @ts-expect-error The same requirement applies to batch inputs.
referenceContext.createJobs(referenceWithUnknown, ['hello'])
const optionalNumber = defineQueue({
	name: 'optionalNumber',
	inputSchema: z.number().optional(),
	processFn: () => {}
})
declare const optionalReference: typeof inlineOptional | typeof optionalNumber
referenceContext.createJob(optionalReference)
referenceContext.createJob(optionalReference, undefined)
// @ts-expect-error Optional input is safe to omit only if every target allows it.
referenceContext.createJob(selectedReference)
// @ts-expect-error The optional union still rejects an input invalid for one target.
referenceContext.createJob(optionalReference, 'hello')

// Constructor validation also covers definitions built without defineQueue.
const mismatchedDefinition = {
	name: 'mismatched',
	inputSchema: z.string(),
	processFn: (payload: number) => {
		void payload
	}
} as const
const mismatchedOptions = {
	pgPool: pool,
	queues: [mismatchedDefinition] as const
}
// @ts-expect-error A number handler cannot process a string schema.
createBetterWorker(mismatchedOptions)
// @ts-expect-error The harness uses the same schema/handler validation.
createTestHarness([mismatchedDefinition])
const missingInitializer = {
	name: 'missingInitializer',
	cron: '* * * * *',
	inputSchema: z.string(),
	processFn: () => {}
} as const
const missingInitializerOptions = {
	pgPool: pool,
	queues: [missingInitializer] as const
}
// @ts-expect-error Manually constructed cron-init definitions still require initFn.
createBetterWorker(missingInitializerOptions)
// @ts-expect-error The harness also checks missing inline initializers.
createTestHarness([missingInitializer])
const regularWithInitializer = {
	name: 'regularWithInitializer',
	inputSchema: z.string(),
	initFn: () => ['hello'] as const,
	processFn: () => {}
} as const
const regularWithInitializerOptions = {
	pgPool: pool,
	queues: [regularWithInitializer] as const
}
// @ts-expect-error An inline initializer requires a cron schedule.
createBetterWorker(regularWithInitializerOptions)
// @ts-expect-error A regular harness queue cannot have an initializer.
createTestHarness([regularWithInitializer])
const manualDefinition = {
	name: 'manual',
	inputSchema: z.string().transform((value) => value.length),
	processFn: (length: number) => {
		void length
	}
} as const
createBetterWorker({ pgPool: pool, queues: [manualDefinition] })
createTestHarness([manualDefinition]).process('manual', 'hello')

declare const erasedContract: QueueContract
if (hasInputSchema(erasedContract)) {
	// @ts-expect-error Guard narrowing preserves readonly schema fields.
	erasedContract.inputSchema = z.string()
}

// Derived job options receive pre-transform input; cron queues have no input.
const derived = defineQueue({
	name: 'derived',
	inputSchema: z.object({
		shop: z.string(),
		size: z.string().transform(Number)
	}),
	deriveJobOptions: (input) => {
		const size: string = input.size
		// @ts-expect-error Derive input is typed, not any
		void input.missing
		return { queueName: `shop:${input.shop}`, jobKey: size }
	},
	processFn: async (payload, ctx) => {
		const size: number = payload.size
		if (size > 1) return ctx.continue({ runAt: new Date() })
		const never: never = await ctx.continue()
		return never
	}
})
// @ts-expect-error Plain cron queues have no input to derive from
defineQueue({
	name: 'derivedCron',
	cron: '* * * * *',
	deriveJobOptions: () => ({})
})
const processWorker = createBetterWorker({
	pgPool: pool,
	queues: [derived]
})
createBetterWorker({
	pgPool: pool,
	queues: [derived],
	// @ts-expect-error 3.0 splits work with worker pools, not `process`
	process: ['derived']
})
async function prepared() {
	const job = await processWorker.prepareJob('derived', {
		shop: 's',
		size: '1'
	})
	const text: string = job.text
	const values: (string | number | boolean | null)[] = job.values
	await client.prepareJobs('email', [{ to: 'person' }])
	// @ts-expect-error Prepared jobs keep payload correlation
	await client.prepareJob('email', 'hello')
	return [text, values]
}
void prepared

// Existing one-argument advanced adapters remain assignable.
declare const oldAdapter: {
	addJob: advanced.EnqueueAdapter['addJob']
	addJobs(
		specs: Parameters<advanced.EnqueueAdapter['addJobs']>[0]
	): ReturnType<advanced.EnqueueAdapter['addJobs']>
}
const compatibleAdapter: advanced.EnqueueAdapter = oldAdapter
void compatibleAdapter
defineQueue({
	name: 'asyncDerived',
	inputSchema: z.string(),
	// @ts-expect-error Derived options must be synchronous.
	deriveJobOptions: async () => ({})
})
// @ts-expect-error Prepared calls require correlated names and inputs.
client.prepareJob(name, payload)
// @ts-expect-error Plain cron queues cannot be prepared as batches.
client.prepareJobs('tick', [undefined])

// Progress is typed by an optional progressSchema and readable by producers.
const progressContracts = defineQueues([
	defineQueue({
		name: 'progressed',
		inputSchema: z.string(),
		progressSchema: z.object({ phase: z.string(), done: z.number() })
	}),
	defineQueue({ name: 'plain', inputSchema: z.string() })
])
createBetterWorker({
	pgPool: pool,
	queues: progressContracts,
	handlers: {
		progressed: async (_input, ctx) => {
			const done: number | undefined = ctx.progress.get()?.done
			void done
			await ctx.progress.set({ phase: 'fetch', done: 1 })
			// @ts-expect-error Progress follows progressSchema input.
			await ctx.progress.set({ phase: 'fetch' })
		},
		plain: async (_input, ctx) => {
			await ctx.progress.set({ any: ['json', 1, null] })
			// @ts-expect-error Untyped progress still accepts only JSON.
			await ctx.progress.set(new Date())
		}
	}
})
const progressClient = createJobClient({
	pgPool: pool,
	queues: progressContracts
})
progressClient.getJobProgress('progressed', '1').then((job) => {
	const phase: string | undefined = job?.progress?.phase
	void phase
})
// @ts-expect-error Progress readers take a queue name from the registry.
progressClient.getJobProgress('missing', '1')
const inlineProgress = defineQueue({
	name: 'inlineProgress',
	cron: '* * * * *',
	progressSchema: z.number(),
	processFn: async (_payload, ctx) => {
		const value: number | undefined = ctx.progress.get()
		void value
		// @ts-expect-error Inline progress follows progressSchema input.
		await ctx.progress.set('text')
	}
})
createTestHarness(defineQueues([inlineProgress]))

// Waits: child outputs are typed from outputSchema in both registration styles.
const waitContracts = defineQueues([
	defineQueue({
		name: 'fetchAccount',
		inputSchema: z.object({ accountId: z.string() }),
		outputSchema: z.object({ upserted: z.number() })
	}),
	defineQueue({ name: 'syncAll', inputSchema: z.array(z.string()) })
])
createBetterWorker({
	pgPool: pool,
	queues: waitContracts,
	handlers: {
		fetchAccount: async ({ accountId }) => ({ upserted: accountId.length }),
		syncAll: async (accountIds, ctx) => {
			const results = await ctx.step.batchTriggerAndWait(
				'fetch-all-v1',
				waitContracts[0],
				accountIds.map((accountId) => ({ accountId })),
				{ timeout: 60_000 }
			)
			for (const result of results) {
				if (result.ok) {
					const upserted: number = result.output.upserted
					void upserted
				} else {
					const error: import('better-graphile-worker').ChildJobFailedError =
						result.error
					void error
				}
			}
			const single = await ctx.step.triggerAndWait(
				'fetch-one-v1',
				waitContracts[0],
				{
					accountId: 'a'
				}
			)
			if (!single.ok) throw single.error
			// @ts-expect-error Waited inputs use the child's producer input
			await ctx.step.triggerAndWait('bad', waitContracts[0], { accountId: 1 })
			const [one, two] = await ctx.step.batchTriggerAndWait(
				'pair-v1',
				waitContracts[0],
				[{ accountId: 'a' }, { accountId: 'b' }]
			)
			const pair: [boolean, boolean] = [one.ok, two.ok]
			void pair
			// @ts-expect-error A handlers registry waits only on its own queues
			await ctx.step.triggerAndWait('other', inlineCount, 'text')
		}
	}
})
createBetterWorker({
	pgPool: pool,
	queues: waitContracts,
	handlers: {
		// @ts-expect-error Handlers return their outputSchema's input
		fetchAccount: async () => ({ upserted: 'many' }),
		syncAll: async () => {}
	}
})
export type WaitedOutput = Assert<
	Equal<
		import('better-graphile-worker').InferOutput<(typeof waitContracts)[0]>,
		{ upserted: number }
	>
>

// Worker pools: queues name a runner, and the pool requires options for each runner.
const turnQueue = defineQueue({
	name: 'turnReply',
	runner: 'turn',
	inputSchema: z.object({ id: z.string() })
})
const batchQueue = defineQueue({
	name: 'nightly',
	runner: 'batch',
	cron: '0 3 * * *'
})
const pooled = defineQueues([turnQueue, batchQueue])
const runners = {
	turn: { concurrency: 10, pollInterval: 100, secondLookOnNotify: 10 },
	batch: { concurrency: 2 }
}
const workerPool = createBetterWorkerPool({
	pgPool: new Pool({ max: pgPoolSize(runners) }),
	queues: pooled,
	handlers: { turnReply: async ({ id }) => void id, nightly: async () => {} },
	runners,
	payloadMode: 'json-compat',
	otel: { api: otel, metrics: true }
})
void workerPool.jobs.turnReply({ id: 'a' })
void workerPool.runners.batch.getCompletedJobs()
createCli(workerPool)
createBetterWorkerPool({
	pgPool: pool,
	queues: pooled,
	handlers: { turnReply: async () => {}, nightly: async () => {} },
	// @ts-expect-error Every runner a queue names needs options
	runners: { turn: {} }
})
export const transactional = async (tx: PrismaTransactionLike) =>
	runPreparedJob(tx, await workerPool.prepareJob('turnReply', { id: 'a' }))
// Prisma's own signature, so its transaction client fits runPreparedJob.
type PrismaTransactionLike = {
	// biome-ignore lint/suspicious/noExplicitAny: mirrors Prisma's $queryRawUnsafe
	$queryRawUnsafe<T = unknown>(query: string, ...values: any[]): Promise<T>
}

// A runner Graphile stops by itself is reported through a typed hook.
createBetterWorker({
	pgPool: pool,
	queues: [defineQueue({ name: 'hooked', inputSchema: z.string() })],
	handlers: { hooked: async () => {} },
	hooks: {
		onRunnerStopped: (event: publicApi.RunnerStoppedEvent) => {
			const runner: string | undefined = event.runner
			const attempt: number = event.restartAttempt
			const wait: number = event.restartInMs
			void [runner, attempt, wait, event.error]
		}
	}
})

// A transaction seam without a type parameter fits as well as Prisma's own signature.
type PlainTransaction = {
	readonly $queryRawUnsafe: (
		query: string,
		...values: unknown[]
	) => PromiseLike<unknown>
}
export const plainTransactional = async (
	tx: PlainTransaction,
	prismaTx: PrismaTransactionLike
) => {
	const raw: RawQueryClient[] = [tx, prismaTx]
	void raw
	const prepared = await workerPool.prepareJob({
		task: 'turnReply',
		payload: { id: 'a' }
	})
	const ids: string[] = await runPreparedJob(tx, prepared, {
		required: true
	})
	const id: string | null = await workerPool.enqueueInTransaction(
		tx,
		{ task: 'turnReply', payload: { id: 'a' } },
		{ required: true }
	)
	return [ids, id]
}
// Prisma 8's own signatures, so its transaction fits as well.
type Prisma8TransactionLike = {
	readonly raw: {
		readonly sql: (
			strings: TemplateStringsArray,
			...values: (string | number | boolean | bigint | Uint8Array)[]
		) => {
			returnsRow<
				Spec extends Record<
					string,
					string | { codecId: string; nullable?: boolean }
				>
			>(spec: Spec): { build(): { readonly row: Spec } }
			affectedCount(): { build(): { readonly count: true } }
		}
	}
	query<Row>(
		plan: { readonly row: Row },
		options?: { readonly signal?: AbortSignal }
	): PromiseLike<Row[]>
	execute(plan: { readonly count: true }): Promise<{ affectedRows: number }>
}
export const prisma8Transactional = async (tx: Prisma8TransactionLike) => {
	const client: TransactionClient = tx
	const ids: string[] = await runPreparedJob(
		client,
		await workerPool.prepareJob('turnReply', { id: 'a' })
	)
	const id: string | null = await workerPool.enqueueInTransaction(tx, {
		task: 'turnReply',
		payload: { id: 'a' }
	})
	// @ts-expect-error A client that runs no raw statement is refused
	void workerPool.enqueueInTransaction({}, { task: 'nightly' })
	return [ids, id]
}
// A union of requests prepares without a branch per queue.
export const preparedUnion = (job: publicApi.JobRequest<typeof pooled>) =>
	workerPool.prepareJob(job)
// @ts-expect-error A request payload must match its task
workerPool.prepareJob({ task: 'turnReply', payload: { id: 1 } })
export const errors = [
	publicApi.EnqueueCountError,
	publicApi.EnqueueSkippedError,
	publicApi.DatabaseUnreachableError
]
void workerPool.stop({ probeDatabase: { interval: 1000, timeout: 2000 } })
createCli(workerPool, { migrate: true })

// A pool's runners may outnumber its queues; a defaultRunner takes queues without one.
const looseQueue = defineQueue({
	name: 'loose',
	inputSchema: z.string(),
	processFn: async () => {}
})
const fixedRunners = {
	turn: { concurrency: 10 },
	batch: { concurrency: 2 },
	background: { concurrency: 4 }
}
const partial = createBetterWorkerPool({
	pgPool: pool,
	queues: [looseQueue],
	runners: fixedRunners,
	defaultRunner: 'background'
})
void partial.runners.background
// @ts-expect-error Runners without queues are not started, so the pool has none for them
void partial.runners.turn
createBetterWorkerPool({
	pgPool: pool,
	queues: [],
	runners: fixedRunners
})
pgPoolSize(fixedRunners, { queues: [looseQueue], defaultRunner: 'background' })
createBetterWorkerPool({
	pgPool: pool,
	queues: [looseQueue],
	// @ts-expect-error The defaultRunner needs options
	runners: { turn: {} },
	defaultRunner: 'background'
})
createBetterWorkerPool({
	pgPool: pool,
	// @ts-expect-error Without a defaultRunner, every queue names its runner
	queues: [looseQueue],
	runners: fixedRunners
})
// Test doubles written against 2.7.0 still fit.
export const prepareDouble: publicApi.PrepareJobFn<typeof pooled> = async (
	...args
) => workerPool.prepareJob(...args)
export const enqueueDouble: publicApi.EnqueueInTransactionFn<
	typeof pooled
> = async (_tx: PrismaTransactionLike, _job) => null

// Readonly id arrays, empty workers, defaultRunner pool CLI, and listJobs queue autocomplete.
const readonlyIds = ['1', '2'] as const
void worker.retryJobs(readonlyIds)
void worker.failJobs(readonlyIds, 'manual')
createBetterWorker({ pgPool: pool, queues: [] })
createBetterWorker({ pgPool: pool, queues: [] as const })
createCli(partial)
void worker.listJobs({ queue: 'email' })
void worker.listJobs({ queue: 'gather_cron-init' })
void worker.listJobs({ queue: 'dynamic-queue-name' })

// Spread: cron-init queues and batch options accept a Duration; regular/plain-cron and single jobs reject it.
const spreadContract = defineQueue({
	name: 'spreadContract',
	cron: '0 * * * *',
	spread: '45m',
	inputSchema: z.object({ id: z.string() })
})
const spreadInline = defineQueue({
	name: 'spreadInline',
	cron: '0 * * * *',
	spread: 30_000,
	inputSchema: z.object({ id: z.string() }),
	initFn: () => [{ id: '1' }],
	processFn: () => {}
})
void [spreadContract, spreadInline]
// @ts-expect-error Regular queues cannot configure cron-init spread.
defineQueue({ name: 'badSpreadRegular', inputSchema: z.string(), spread: '5m' })
// @ts-expect-error Plain cron queues have no fan-out to spread.
defineQueue({ name: 'badSpreadCron', cron: '0 * * * *', spread: '5m' })
defineQueue({
	name: 'badSpreadDuration',
	cron: '0 * * * *',
	// @ts-expect-error Spread requires a valid Duration unit.
	spread: '5 mins',
	inputSchema: z.string()
})
client.createJobs('email', [{ to: 'person' }], { spread: '10m' })
client.prepareJobs('email', [{ to: 'person' }], { spread: 60_000 })
// @ts-expect-error Single-job enqueue does not accept spread.
client.createJob('email', { to: 'person' }, { spread: '10m' })
// @ts-expect-error Batch spread requires a valid Duration.
client.createJobs('email', [{ to: 'person' }], { spread: '10 mins' })
const defSpread: number | null = worker.getQueueDefinitions()[0]!.spread
void defSpread
