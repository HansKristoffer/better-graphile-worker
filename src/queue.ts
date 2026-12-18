import type { CronItemOptions, CronMatcher, JobHelpers } from 'graphile-worker'
import type z from 'zod'
import type { JobLogger, JobSpan, PermanentFailureEvent } from './hooks.js'
import type { ProgressOf } from './progress.js'
import type { JobStep } from './steps.js'
import type { JsonCompatible } from './validation.js'
import type { Duration } from './job-options.js'
import type {
	CreateJobFn,
	CreateJobsFn,
	CreateJobForQueueFn,
	CreateJobsForQueueFn,
	InferInput,
	InferPayload
} from './types.js'

export type { JobLogger, JobSpan }

export type CronSchedule = string | readonly string[] | CronMatcher

export type QueueCronOptions = Pick<
	CronItemOptions,
	| 'backfillPeriod'
	| 'maxAttempts'
	| 'queueName'
	| 'priority'
	| 'jobKey'
	| 'jobKeyMode'
> & {
	identifier?: string
}

/** Per-job options derived from the wire input; explicit call options take precedence. */
export type DerivedJobOptions = {
	queueName?: string
	jobKey?: string
	jobKeyMode?: 'replace' | 'preserve_run_at' | 'unsafe_dedupe'
	priority?: number
	flags?: readonly string[]
	/** Run no earlier than this long after the enqueue, such as a debounce with `replace`. */
	delay?: Duration
	idempotencyKey?: string
	idempotencyTtl?: Duration
}

export type JobCronMeta = {
	ts: Date
	backfilled?: boolean
}

export type ContinueOptions = {
	/** When the continuation may start; defaults to now. */
	runAt?: Date | string
}

export function parseContinueRunAt(
	options: ContinueOptions | undefined
): Date | undefined {
	if (options?.runAt === undefined) return undefined
	const runAt = new Date(options.runAt)
	if (!Number.isFinite(runAt.getTime()))
		throw new RangeError('runAt must be a valid timestamp')
	return runAt
}

/** Structural Zod v4 schema handle; avoids classic-interface variance checks at scale. */
export type ZodSchemaLike = {
	readonly _zod: {
		readonly input: unknown
		readonly output: unknown
	}
}

/** Zod v4 parser shape required at runtime by queue schemas. */
export type ZodParserSchema = ZodSchemaLike & {
	safeParse(data: unknown): {
		readonly success: boolean
		readonly data?: unknown
		readonly error?: {
			readonly issues: readonly {
				readonly path: PropertyKey[]
				readonly message: string
			}[]
		}
	}
	safeParseAsync(data: unknown): Promise<{
		readonly success: boolean
		readonly data?: unknown
		readonly error?: {
			readonly issues: readonly {
				readonly path: PropertyKey[]
				readonly message: string
			}[]
		}
	}>
	parseAsync(data: unknown): Promise<unknown>
}

/** Lightweight supertype of `QueueContract` for generic constraints without `z.ZodType` variance checks. */
export type AnyQueueContract = QueueContract<
	string,
	ZodSchemaLike | undefined,
	ZodSchemaLike | undefined,
	ZodSchemaLike | undefined
>

/** Context object passed to process and init functions */
export type JobContext<
	TQueues extends readonly AnyQueueContract[] = readonly QueueContract[],
	TName extends string = string,
	TProgress = ProgressOf<
		ProgressSchemaOf<Extract<TQueues[number], { name: TName }>>
	>
> = {
	jobId: string
	queue: TName
	attempt: number
	maxAttempts: number
	logger: JobLogger
	span: JobSpan
	helpers: JobHelpers
	/**
	 * Aborts on graceful shutdown, or with a `JobTimeoutError` reason when the attempt
	 * exceeds its queue's `timeout`.
	 */
	signal: AbortSignal
	createJob: CreateJobFn<TQueues>
	createJobs: CreateJobsFn<TQueues>
	cron?: JobCronMeta | undefined
	step: JobStep<TQueues[number]>
	/** Progress readable from outside the worker; typed by the queue's `progressSchema`. */
	progress: TProgress
	/**
	 * End this run successfully and enqueue the same job again (same input, lane, key,
	 * priority, flags, steps and progress, fresh attempts). Code after it never runs.
	 */
	continue(options?: ContinueOptions): Promise<never>
}

export type QueueContract<
	TName extends string = string,
	TSchema extends ZodSchemaLike | undefined = z.ZodType | undefined,
	TProgress extends ZodSchemaLike | undefined = z.ZodType | undefined,
	TOutput extends ZodSchemaLike | undefined = z.ZodType | undefined
> = {
	readonly name: TName
	readonly inputSchema?: TSchema
	/** Validates `ctx.progress.set()` values; its output must be JSON. */
	readonly progressSchema?: TProgress
	/**
	 * Validates the handler's return value, which `ctx.step.triggerAndWait` hands to a
	 * waiting parent. The handler returns its input type; the parent receives its output.
	 */
	readonly outputSchema?: TOutput
	readonly maxAttempts?: number
	/**
	 * How long to wait before each retry of a failed attempt: entry `n` follows attempt `n`
	 * and the last entry repeats. Never sooner than Graphile's own backoff; a thrown
	 * `RetryAtError` wins.
	 */
	readonly retryDelay?: Duration | readonly Duration[]
	readonly priority?: number
	readonly flags?: readonly string[]
	/**
	 * Fail an attempt that runs longer than this many milliseconds. Each retry and
	 * continuation starts a fresh clock. Overrides the worker's `defaultTimeout`; `false`
	 * means no limit.
	 */
	readonly timeout?: number | false
	/**
	 * Serialize jobs: `true` uses the queue name, a string is a custom Graphile `queueName`.
	 * Plain cron queues (no `inputSchema`) are serial unless this is `false`, so a slow tick
	 * never overlaps the next one.
	 */
	readonly serial?: boolean | string
	/** The `createBetterWorkerPool` runner that executes this queue's jobs. */
	readonly runner?: string
	readonly cron?: CronSchedule
	readonly cronOptions?: Readonly<QueueCronOptions>
	/** Spread a cron-init fan-out across this duration with stratified jitter. */
	readonly spread?: Duration
	/** Synchronous, pure: derive a lane, key, priority or flags from each job's wire input. */
	deriveJobOptions?(
		input: TSchema extends ZodSchemaLike
			? NoInfer<TSchema>['_zod']['input']
			: never
	): DerivedJobOptions
}

/** A queue's `progressSchema`, or undefined when it has none. */
export type ProgressSchemaOf<Q> = Q extends {
	readonly progressSchema?: infer P extends ZodSchemaLike | undefined
}
	? P
	: undefined

/** A queue's `outputSchema`, or undefined when it has none. */
export type OutputSchemaOf<Q> = Q extends {
	readonly outputSchema?: infer O extends ZodSchemaLike | undefined
}
	? O
	: undefined

/** What a handler returns: its `outputSchema` input, or nothing without one. */
export type ProcessResult<O> = [O] extends [ZodSchemaLike]
	? JsonOutput<O['_zod']['input']> | Promise<JsonOutput<O['_zod']['input']>>
	: Promise<void> | void
/** Outputs are stored as JSON; encode dates as strings and transform them back. */
type JsonOutput<T> = [Exclude<T, undefined>] extends [
	JsonCompatible<Exclude<T, undefined>>
]
	? T
	: never

/**
 * Runs once a job of the queue has failed for good, however its last attempt ended (see
 * `PermanentFailureEvent['reason']`), with the job's wire input. It can run more than
 * once for a job, so make it idempotent; its own failure is logged and changes nothing.
 */
export type QueueFailureHandler<Input> = (
	input: Input,
	event: PermanentFailureEvent
) => void | Promise<void>

/** Shared contracts cannot carry competing inline handler implementations. */
export type HandlerFreeQueueContract<
	Q extends AnyQueueContract = AnyQueueContract
> = Q & {
	readonly processFn?: never
	readonly initFn?: never
	readonly onPermanentFailure?: never
}

export type RegularQueueContract<
	S extends ZodSchemaLike,
	N extends string = string,
	P extends ZodSchemaLike | undefined = undefined,
	O extends ZodSchemaLike | undefined = undefined
> = QueueContract<N, S, P, O> & {
	readonly inputSchema: S
	readonly cron?: never
	readonly cronOptions?: never
	readonly spread?: never
}
export type CronQueueContract<
	N extends string = string,
	P extends ZodSchemaLike | undefined = undefined
> = QueueContract<N, undefined, P, undefined> & {
	readonly cron: CronSchedule
	readonly inputSchema?: never
	readonly deriveJobOptions?: never
	readonly spread?: never
}
export type CronInitQueueContract<
	S extends ZodSchemaLike,
	N extends string = string,
	P extends ZodSchemaLike | undefined = undefined,
	O extends ZodSchemaLike | undefined = undefined
> = QueueContract<N, S, P, O> & {
	readonly cron: CronSchedule
	readonly inputSchema: S
}

/** Inline handlers enqueue through queue references to preserve schema inference. */
export type InlineJobContext<
	TName extends string = string,
	TProgress = ProgressOf<undefined>
> = Omit<
	JobContext<readonly AnyQueueContract[], TName, TProgress>,
	'createJob' | 'createJobs'
> & {
	createJob: CreateJobForQueueFn
	createJobs: CreateJobsForQueueFn
}

type InlineProcessHandler<
	S extends ZodSchemaLike | undefined,
	N extends string,
	P extends ZodSchemaLike | undefined,
	O extends ZodSchemaLike | undefined = undefined
> = (
	payload: S extends ZodSchemaLike ? S['_zod']['output'] : undefined,
	ctx: InlineJobContext<N, ProgressOf<P>>
) => ProcessResult<O>

export type RegularQueue<
	S extends ZodSchemaLike,
	N extends string = string,
	P extends ZodSchemaLike | undefined = undefined,
	O extends ZodSchemaLike | undefined = undefined
> = RegularQueueContract<S, N, P, O> & {
	readonly processFn: InlineProcessHandler<
		NoInfer<S>,
		NoInfer<N>,
		NoInfer<P>,
		NoInfer<O>
	>
	readonly initFn?: never
	readonly onPermanentFailure?: QueueFailureHandler<NoInfer<S>['_zod']['input']>
}
export type CronQueue<
	N extends string = string,
	P extends ZodSchemaLike | undefined = undefined
> = CronQueueContract<N, P> & {
	readonly processFn: InlineProcessHandler<undefined, NoInfer<N>, NoInfer<P>>
	readonly initFn?: never
	readonly onPermanentFailure?: QueueFailureHandler<undefined>
}
export type CronInitQueue<
	S extends ZodSchemaLike,
	N extends string = string,
	P extends ZodSchemaLike | undefined = undefined,
	O extends ZodSchemaLike | undefined = undefined
> = CronInitQueueContract<S, N, P, O> & {
	readonly processFn: InlineProcessHandler<
		NoInfer<S>,
		NoInfer<N>,
		NoInfer<P>,
		NoInfer<O>
	>
	readonly initFn: (
		ctx: InlineJobContext<`${NoInfer<N>}_cron-init`>
	) =>
		| Promise<readonly NoInfer<S>['_zod']['input'][]>
		| readonly NoInfer<S>['_zod']['input'][]
	/** Called for the queue's jobs, not for a failed `initFn` run. */
	readonly onPermanentFailure?: QueueFailureHandler<NoInfer<S>['_zod']['input']>
}

/** Handler presence only; concrete definitions retain their schema and context. */
export type RunnableQueue = AnyQueueContract & {
	readonly processFn: (...args: never[]) => unknown
}

/** Validate schema/handler agreement even for manually constructed definitions. */
type InlineQueueDefinition<Q extends AnyQueueContract> = Q extends {
	cron: CronSchedule
	inputSchema: infer S extends ZodSchemaLike
}
	? CronInitQueue<S, Q['name'], ProgressSchemaOf<Q>, OutputSchemaOf<Q>>
	: Q extends { inputSchema: infer S extends ZodSchemaLike }
		? RegularQueue<S, Q['name'], ProgressSchemaOf<Q>, OutputSchemaOf<Q>>
		: Q extends { cron: CronSchedule }
			? CronQueue<Q['name'], ProgressSchemaOf<Q>>
			: never

export type InlineQueues<T extends readonly AnyQueueContract[]> = {
	[K in keyof T]: InlineQueueDefinition<T[K]>
}

/** A defined queue's literal `runner`, so a worker pool can require a runner for it. */
export type QueueRunner<R extends string> = [R] extends [never]
	? unknown
	: { readonly runner: R }
type WithRunner<R extends string> = { readonly runner?: R }

/** When `progressSchema` or `outputSchema` is omitted, TS falls back to the parameter constraint; normalize it to `undefined` in returned contracts so they stay assignable to `QueueContract`. */
type ResolveOptionalSchema<T> = [ZodParserSchema] extends [T] ? undefined : T

/** Define a queue with inferred inline handlers, or a shared handler-free contract. */
export function defineQueue<
	S extends ZodParserSchema,
	const N extends string,
	P extends ZodParserSchema | undefined = undefined,
	O extends ZodParserSchema | undefined = undefined,
	const R extends string = never
>(
	config: RegularQueue<S, N, P, O> & WithRunner<R>
): RegularQueue<S, N, ResolveOptionalSchema<P>, ResolveOptionalSchema<O>> &
	QueueRunner<R>
export function defineQueue<
	const N extends string,
	P extends ZodParserSchema | undefined = undefined,
	const R extends string = never
>(
	config: CronQueue<N, P> & WithRunner<R>
): CronQueue<N, ResolveOptionalSchema<P>> & QueueRunner<R>
export function defineQueue<
	S extends ZodParserSchema,
	const N extends string,
	P extends ZodParserSchema | undefined = undefined,
	O extends ZodParserSchema | undefined = undefined,
	const R extends string = never
>(
	config: CronInitQueue<S, N, P, O> & WithRunner<R>
): CronInitQueue<S, N, ResolveOptionalSchema<P>, ResolveOptionalSchema<O>> &
	QueueRunner<R>
export function defineQueue<
	S extends ZodParserSchema,
	const N extends string,
	P extends ZodParserSchema | undefined = undefined,
	O extends ZodParserSchema | undefined = undefined,
	const R extends string = never
>(
	config: HandlerFreeQueueContract<RegularQueueContract<S, N, P, O>> &
		WithRunner<R>
): RegularQueueContract<
	S,
	N,
	ResolveOptionalSchema<P>,
	ResolveOptionalSchema<O>
> &
	QueueRunner<R>
export function defineQueue<
	const N extends string,
	P extends ZodParserSchema | undefined = undefined,
	const R extends string = never
>(
	config: HandlerFreeQueueContract<CronQueueContract<N, P>> & WithRunner<R>
): CronQueueContract<N, ResolveOptionalSchema<P>> & QueueRunner<R>
export function defineQueue<
	S extends ZodParserSchema,
	const N extends string,
	P extends ZodParserSchema | undefined = undefined,
	O extends ZodParserSchema | undefined = undefined,
	const R extends string = never
>(
	config: HandlerFreeQueueContract<CronInitQueueContract<S, N, P, O>> &
		WithRunner<R>
): CronInitQueueContract<
	S,
	N,
	ResolveOptionalSchema<P>,
	ResolveOptionalSchema<O>
> &
	QueueRunner<R>
export function defineQueue(config: AnyQueueContract): AnyQueueContract {
	return config
}

type ProcessHandler<
	Q extends AnyQueueContract,
	T extends readonly AnyQueueContract[]
> = (
	payload: InferPayload<Q>,
	ctx: JobContext<T, Q['name'], ProgressOf<ProgressSchemaOf<Q>>>
) => ProcessResult<OutputSchemaOf<Q>>
export type QueueHandlers<T extends readonly AnyQueueContract[]> = {
	[Q in T[number] as Q['name']]: Q extends {
		cron: CronSchedule
		inputSchema: ZodSchemaLike
	}
		? {
				processFn: ProcessHandler<Q, T>
				initFn: (
					ctx: JobContext<T, `${Q['name']}_cron-init`, ProgressOf<undefined>>
				) => Promise<readonly InferInput<Q>[]> | readonly InferInput<Q>[]
				onPermanentFailure?: QueueFailureHandler<InferInput<Q>>
			}
		:
				| ProcessHandler<Q, T>
				| {
						processFn: ProcessHandler<Q, T>
						onPermanentFailure?: QueueFailureHandler<InferInput<Q>>
				  }
}

/** Suffix automatically appended to cron init task names. */
export const CRON_INIT_SUFFIX = '_cron-init' as const

/** Preserve concrete schemas and names when narrowing contract variants. */
type NarrowQueue<Q, Shape> = Q extends Shape ? Q : Q & Readonly<Shape>

export function isCronInitQueue<Q extends AnyQueueContract>(
	queue: Q
): queue is NarrowQueue<Q, { cron: CronSchedule; inputSchema: z.ZodType }> {
	return queue.cron !== undefined && queue.inputSchema !== undefined
}

export function isRegularQueue<Q extends AnyQueueContract>(
	queue: Q
): queue is NarrowQueue<Q, { inputSchema: z.ZodType; cron?: undefined }> {
	return (
		'inputSchema' in queue &&
		queue.inputSchema !== undefined &&
		queue.cron === undefined
	)
}

export function isCronQueue<Q extends AnyQueueContract>(
	queue: Q
): queue is NarrowQueue<Q, { cron: CronSchedule; inputSchema?: undefined }> {
	return queue.cron !== undefined && queue.inputSchema === undefined
}

export function getQueueType(
	queue: AnyQueueContract
): 'regular' | 'cron' | 'cron-init' {
	if (queue.cron !== undefined && queue.inputSchema !== undefined)
		return 'cron-init'
	if (isCronQueue(queue)) return 'cron'
	return 'regular'
}

export function hasInputSchema<Q extends AnyQueueContract>(
	queue: Q
): queue is NarrowQueue<Q, { inputSchema: z.ZodType }> {
	return 'inputSchema' in queue && queue.inputSchema !== undefined
}

export function formatCronSchedule(
	cron: CronSchedule | undefined
): string | null {
	if (cron === undefined) return null
	if (typeof cron === 'string') return cron
	if (typeof cron === 'function') return '[function]'
	return cron.join(', ')
}

/** The lane a queue's jobs use; a plain cron queue (`plainCron`) is serial by default. */
export function resolveSerialQueueName(
	serial: boolean | string | undefined,
	queueName: string,
	plainCron = false
): string | undefined {
	if (serial === true || (serial === undefined && plainCron)) return queueName
	if (typeof serial === 'string') return serial
	return undefined
}
