import type {
	AnyQueueContract,
	OutputSchemaOf,
	ProgressSchemaOf,
	ZodSchemaLike
} from './queue.js'
import type { JobProgressSnapshot, ProgressValueOf } from './progress.js'
import type { BatchJobOptions, JobOptions } from './job-options.js'
import type { PayloadEnvelope } from './payload.js'
import type {
	EnqueueInTransactionOptions,
	TransactionClient
} from './prisma.js'

export type { JobOptions, BatchJobOptions }
export type QueueName<TQueues extends readonly AnyQueueContract[]> =
	TQueues[number]['name']
type ExtractQueue<
	T extends string,
	TQueues extends readonly AnyQueueContract[]
> = Extract<TQueues[number], { name: T }>

type SchemaValues<S, Kind extends 'input' | 'output'> = S extends ZodSchemaLike
	? S['_zod'][Kind]
	: never
export type InferInput<Q> = Q extends {
	inputSchema: infer S extends ZodSchemaLike
}
	? S['_zod']['input']
	: Q extends { inputSchema?: infer S }
		? SchemaValues<S, 'input'> | undefined
		: undefined
export type InferPayload<Q> = Q extends {
	inputSchema: infer S extends ZodSchemaLike
}
	? S['_zod']['output']
	: Q extends { inputSchema?: infer S }
		? SchemaValues<S, 'output'> | undefined
		: undefined
/** What a waiting parent receives from a child: its `outputSchema` output, or undefined. */
export type InferOutput<Q> = Q extends unknown
	? OutputSchemaOf<Q> extends infer O extends ZodSchemaLike
		? O['_zod']['output']
		: undefined
	: never

export type QueueInput<
	T extends string,
	TQueues extends readonly AnyQueueContract[]
> = InferInput<ExtractQueue<T, TQueues>>
export type QueuePayload<
	T extends string,
	TQueues extends readonly AnyQueueContract[]
> = InferPayload<ExtractQueue<T, TQueues>>
/** The value a queue's `ctx.progress` stores, from its `progressSchema` output. */
export type QueueProgress<
	T extends string,
	TQueues extends readonly AnyQueueContract[]
> = ProgressValueOf<ProgressSchemaOf<ExtractQueue<T, TQueues>>>
/** Read a job's progress by queue name and id; null when the job no longer exists. */
export type GetJobProgressFn<TQueues extends readonly AnyQueueContract[]> = <
	T extends QueueName<TQueues>
>(
	queue: T,
	jobId: string
) => Promise<JobProgressSnapshot<QueueProgress<T, TQueues>> | null>
export type InputsOf<TQueues extends readonly AnyQueueContract[]> = {
	[Q in TQueues[number] as Q['name']]: InferInput<Q>
}
export type PayloadsOf<TQueues extends readonly AnyQueueContract[]> = {
	[Q in TQueues[number] as Q['name']]: InferPayload<Q>
}
/** Raw Graphile task payloads must use the current envelope around producer input. */
export type TasksOf<TQueues extends readonly AnyQueueContract[]> = {
	[Q in TQueues[number] as Q['name']]: PayloadEnvelope<InferInput<Q>>
} & {
	[Q in Extract<
		TQueues[number],
		{ cron: unknown; inputSchema: ZodSchemaLike }
	> as `${Q['name']}_cron-init`]: PayloadEnvelope<undefined>
}
export type JobInputArgs<Input> = undefined extends Input
	? [data?: Input, options?: JobOptions]
	: [data: Input, options?: JobOptions]
export type EnqueueArgs<Q> = Q extends AnyQueueContract
	? [queueName: Q['name'], ...args: JobInputArgs<InferInput<Q>>]
	: never
export type CreateJobFn<TQueues extends readonly AnyQueueContract[]> =
	string extends QueueName<TQueues>
		? (
				queueName: string,
				data?: unknown,
				options?: JobOptions
			) => Promise<string | null>
		: (...args: EnqueueArgs<TQueues[number]>) => Promise<string | null>
type BatchArgs<Q> = Q extends { inputSchema: ZodSchemaLike }
	? [
			queueName: Q extends AnyQueueContract ? Q['name'] : never,
			data: readonly InferInput<Q>[],
			options?: BatchJobOptions
		]
	: never
export type CreateJobsFn<TQueues extends readonly AnyQueueContract[]> =
	string extends QueueName<TQueues>
		? (
				queueName: string,
				data: readonly unknown[],
				options?: BatchJobOptions
			) => Promise<string[]>
		: (...args: BatchArgs<TQueues[number]>) => Promise<string[]>

/** Enqueue SQL to run in the caller's own transaction; it has no effect until executed. */
export type PreparedJob = {
	readonly queue: string
	/** Returns one `id` row per created job. */
	readonly text: string
	readonly values: (string | number | boolean | null)[]
	/** How many `id` rows the statement must return: one per job, 0 when skipped. */
	readonly count: number
	/** True when `shouldSkipEnqueue` applied; the statement then inserts nothing. */
	readonly skipped: boolean
}

export type PrepareJobFn<TQueues extends readonly AnyQueueContract[]> =
	string extends QueueName<TQueues>
		? (
				queueName: string,
				data?: unknown,
				options?: JobOptions
			) => Promise<PreparedJob>
		: (...args: EnqueueArgs<TQueues[number]>) => Promise<PreparedJob>
/** `prepareJob` with one `JobRequest` object; `worker.prepareJob` takes this and `PrepareJobFn`. */
export type PrepareJobRequestFn<TQueues extends readonly AnyQueueContract[]> = (
	job: JobRequest<TQueues>
) => Promise<PreparedJob>
type RequestFor<Q> = Q extends AnyQueueContract
	? { task: Q['name'] } & (undefined extends InferInput<Q>
			? { payload?: InferInput<Q> }
			: { payload: InferInput<Q> }) &
			JobOptions
	: never
/** One job as an object; `task` picks the queue and types `payload`, so a union of jobs needs no casts. */
export type JobRequest<TQueues extends readonly AnyQueueContract[]> =
	string extends QueueName<TQueues>
		? { task: string; payload?: unknown } & JobOptions
		: RequestFor<TQueues[number]>
/**
 * Prepare a job and run it in a Prisma transaction; null when `shouldSkipEnqueue` applied,
 * unless `required` makes that throw.
 */
export type EnqueueInTransactionFn<
	TQueues extends readonly AnyQueueContract[]
> = {
	// A method keeps `tx` bivariant, so implementations typed with `RawQueryClient` still fit.
	enqueue(
		tx: TransactionClient,
		job: JobRequest<TQueues>,
		options?: EnqueueInTransactionOptions
	): Promise<string | null>
}['enqueue']
export type PrepareJobsFn<TQueues extends readonly AnyQueueContract[]> =
	string extends QueueName<TQueues>
		? (
				queueName: string,
				data: readonly unknown[],
				options?: BatchJobOptions
			) => Promise<PreparedJob>
		: (...args: BatchArgs<TQueues[number]>) => Promise<PreparedJob>

/** A union reference must accept the input regardless of which queue it selects. */
export type ReferenceInput<Q> = (
	Q extends AnyQueueContract
		? (input: InferInput<Q>) => void
		: never
) extends (input: infer Input) => void
	? Input
	: never

/** Infer input from the queue argument alone, including schema transforms/defaults. */
export type CreateJobForQueueFn = <const Q extends AnyQueueContract>(
	queue: Q,
	...args: JobInputArgs<NoInfer<ReferenceInput<Q>>>
) => Promise<string | null>

export type CreateJobsForQueueFn = <
	const Q extends AnyQueueContract & { inputSchema: ZodSchemaLike }
>(
	queue: Q,
	data: readonly NoInfer<ReferenceInput<Q>>[],
	options?: BatchJobOptions
) => Promise<string[]>
export type JobsApi<TQueues extends readonly AnyQueueContract[]> =
	string extends QueueName<TQueues>
		? Readonly<
				Record<
					string,
					(data?: unknown, options?: JobOptions) => Promise<string | null>
				>
			>
		: {
				readonly [Q in TQueues[number] as Q['name']]: (
					...args: JobInputArgs<InferInput<Q>>
				) => Promise<string | null>
			}
export type CronQueueName<TQueues extends readonly AnyQueueContract[]> =
	Extract<TQueues[number], { cron: unknown }>['name']
export type CronInitQueueName<TQueues extends readonly AnyQueueContract[]> =
	Extract<
		TQueues[number],
		{ cron: unknown; inputSchema: ZodSchemaLike }
	>['name']
/** All Graphile task identifiers a registry produces, including `{name}_cron-init`. */
export type TaskIdentifierName<TQueues extends readonly AnyQueueContract[]> =
	| QueueName<TQueues>
	| `${CronInitQueueName<TQueues>}_cron-init`
