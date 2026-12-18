import { compact } from './options.js'
import {
	run,
	runOnce,
	parseCronItems,
	type Runner,
	type RunnerOptions,
	type TaskList,
	type CronItem,
	type CronMatcher,
	type JobHelpers,
	type WorkerEventMap,
	type WorkerEvents,
	type WorkerPool
} from 'graphile-worker'
import { EventEmitter } from 'node:events'
import type { Pool } from 'pg'
import {
	type AnyQueueContract,
	type JobContext,
	CRON_INIT_SUFFIX,
	getQueueType,
	formatCronSchedule,
	parseContinueRunAt,
	resolveSerialQueueName,
	isCronQueue,
	type QueueFailureHandler,
	type ZodParserSchema
} from './queue.js'
import { retryDelayAfter, type NormalizedQueue } from './registry.js'
import type { CompletedJobsStore } from './completed-jobs-store.js'
import type {
	BetterWorkerHooks,
	JobAttributes,
	JobLogger,
	JobSpan,
	LogAttributes,
	PermanentFailureEvent,
	PermanentFailureReason
} from './hooks.js'
import type { CreateJobFn, CreateJobsFn, PreparedJob } from './types.js'
import {
	DEFAULT_GRAPHILE_JOB_MAX_ATTEMPTS,
	parseQueuePayloadSyncOrAsync,
	resolveEnqueueSpec
} from './create-job.js'
import {
	JobContinuedSignal,
	JobSuspendedSignal,
	JobTimeoutError,
	NonRetriableError,
	RetryAtError,
	StepPersistenceError,
	UnknownQueueError,
	WorkerStoppedError
} from './errors.js'
import {
	assertPayloadEnvelope,
	extractCronMetaFromEnvelope,
	extractProducerLinkFromEnvelope,
	isPayloadEnvelope,
	resolveValidTraceparent,
	wrapEnvelope,
	type PayloadEnvelope
} from './payload.js'
import { otelStatusCodes, withActiveSpan, type OtelApi } from './otel.js'
import {
	jobLogger,
	observe,
	reportPermanentFailure,
	resolveJobAttributes
} from './observers.js'
import {
	continueJob,
	enterWait,
	scheduleRetry,
	settleLockedJob,
	writeProgress
} from './private-jobs.js'
import {
	createPgStepStore,
	createStepRunner,
	type WaitBackend
} from './steps.js'
import { encodeQueueOutput, type ChildReport } from './waits.js'
import type { JsonValue } from './validation.js'
import { createProgressRunner, type ProgressRunner } from './progress.js'

export type TaskListRuntime<
	TQueues extends readonly AnyQueueContract[] = readonly AnyQueueContract[]
> = {
	hooks: BetterWorkerHooks
	completedJobs: CompletedJobsStore
	createJob: CreateJobFn<TQueues>
	createJobs: CreateJobsFn<TQueues>
	logger: JobLogger
	schema: string
	otel?: OtelApi | null
	permanentFailure?: 'discard' | 'retain' | undefined
	/** Applies to queues without their own `timeout`, in milliseconds. */
	defaultTimeout?: number | undefined
	/** Record each job's final state in `bgw_job_outcomes`. */
	jobOutcomes?: boolean | undefined
	/** Settles once crash recovery has registered this worker; jobs wait for it. */
	heartbeatReady?: () => Promise<void> | undefined
	/** Every registered queue and prepared enqueue, used by `ctx.step.triggerAndWait`. */
	queues?: readonly AnyQueueContract[] | undefined
	prepareJob?:
		| ((name: string, data?: unknown) => Promise<PreparedJob>)
		| undefined
	prepareJobs?:
		| ((name: string, data: readonly unknown[]) => Promise<PreparedJob>)
		| undefined
	/** Jobs this worker's attempts are running, so a forced shutdown can report them. */
	running?: Map<string, RunningJob> | undefined
	/** Ask the current Graphile worker pool to fetch again. */
	nudge?: (() => void) | undefined
}

/** A running job, as a permanent-failure report would describe it. */
export type RunningJob = {
	event: Omit<PermanentFailureEvent, 'reason' | 'error'>
	hook: QueueFailureHandler<unknown> | undefined
	/** Set once a permanent failure was reported, so no later path reports it again. */
	reported: boolean
}

/**
 * Report the running jobs on their last attempt, which a forced shutdown just failed for
 * good. Their handlers may still be running, detached.
 */
export async function reportShutdownFailures(
	runtime: Pick<TaskListRuntime, 'running' | 'hooks'>
): Promise<void> {
	for (const job of runtime.running?.values() ?? []) {
		if (job.reported || job.event.attempts < job.event.maxAttempts) continue
		job.reported = true
		await reportPermanentFailure(runtime.hooks, job.hook, {
			...job.event,
			reason: 'shutdown',
			error: new Error(
				'The worker shut down before the job finished and failed its last attempt'
			)
		})
	}
}

export { extractProducerLink } from './payload.js'

const EMPTY_ENVELOPE: PayloadEnvelope = Object.freeze(wrapEnvelope(undefined))

const NOOP_ASSERT_ACTIVE = () => {}

/**
 * One run's signal and deadline. JavaScript cannot stop a handler that ignores its
 * signal, so on timeout the run is failed without it: the handler keeps running
 * detached, and everything it starts afterwards through the context is refused.
 */
function createAttempt(parent: AbortSignal, timeout: number | undefined) {
	if (timeout === undefined) {
		return {
			signal: parent,
			assertActive: NOOP_ASSERT_ACTIVE,
			run<T>(work: Promise<T>, _onAbandoned: (error?: unknown) => void) {
				return work
			},
			dispose() {}
		}
	}
	const controller = new AbortController()
	const forward = () => controller.abort(parent.reason)
	if (parent.aborted) forward()
	else parent.addEventListener('abort', forward, { once: true })
	let expired: JobTimeoutError | undefined
	let timer: ReturnType<typeof setTimeout> | undefined
	return {
		signal: controller.signal,
		assertActive() {
			if (expired) throw expired
		},
		/** Settles with `work`, or with a `JobTimeoutError` once the timeout passes. */
		run<T>(work: Promise<T>, onAbandoned: (error?: unknown) => void) {
			return new Promise<T>((resolve, reject) => {
				work.then(resolve, reject)
				timer = setTimeout(() => {
					const error = new JobTimeoutError(timeout)
					expired = error
					controller.abort(error)
					reject(error)
					work.then(() => onAbandoned(), onAbandoned)
				}, timeout)
			})
		},
		dispose() {
			clearTimeout(timer)
			parent.removeEventListener('abort', forward)
		}
	}
}

type Attempt = ReturnType<typeof createAttempt>

type Ending =
	| { kind: 'continued'; jobId: string }
	| { kind: 'waiting'; waitId: string }

/**
 * Writes that can end the run, `ctx.continue()` and waits, one transaction at a time. A
 * committed ending decides the run, even when its timeout fires meanwhile, and only the
 * first wait to suspend gives the attempt back; waits after it still enqueue children.
 */
function createEndings() {
	let ended: Ending | undefined
	let chain: Promise<unknown> | undefined
	return {
		run<T>(work: () => Promise<T>): Promise<T> {
			const result = chain ? chain.then(work, work) : work()
			chain = result.catch(() => {})
			return result
		},
		current: () => ended,
		end(ending: Ending) {
			ended ??= ending
		},
		/** How the run ended, once in-flight endings settle (sync when unused). */
		settled(): Ending | undefined | Promise<Ending | undefined> {
			if (!chain) return ended
			return chain.then(() => ended)
		}
	}
}

type Endings = ReturnType<typeof createEndings>

function createWaitBackend(
	helpers: JobHelpers,
	runtime: TaskListRuntime,
	attempt: Attempt,
	endings: Endings
): WaitBackend {
	return {
		async wait(id, queue, inputs, batch, options) {
			const { queues, prepareJob, prepareJobs } = runtime
			if (!queues || !prepareJob || !prepareJobs)
				throw new Error('This worker runtime cannot enqueue waited children')
			if (!queues.includes(queue))
				throw new UnknownQueueError(
					queue.name,
					queues.map((item) => item.name)
				)
			return endings.run(async () => {
				attempt.assertActive()
				const ended = endings.current()
				if (ended?.kind === 'continued')
					throw new Error(
						'A wait cannot start after ctx.continue(); do not catch its rejection'
					)
				const entered = await enterWait(helpers, runtime.schema, {
					waitId: id,
					count: inputs.length,
					timeout: options?.timeout,
					suspended: ended !== undefined,
					mayHaveKey:
						queue.deriveJobOptions !== undefined ||
						queue.cronOptions?.jobKey !== undefined,
					prepare: () =>
						batch
							? prepareJobs(queue.name, inputs)
							: prepareJob(queue.name, inputs[0])
				})
				if (entered.state === 'suspended') {
					endings.end({ kind: 'waiting', waitId: id })
					throw new JobSuspendedSignal(id)
				}
				return { checkpoint: entered.checkpoint, persisted: true }
			})
		}
	}
}

function createJobContext(
	jobId: string,
	queueName: string,
	span: JobSpan,
	helpers: JobHelpers,
	hooks: BetterWorkerHooks,
	runtime: TaskListRuntime,
	cron: JobContext['cron'],
	envelope: PayloadEnvelope | undefined,
	attempt: Attempt,
	progress: ProgressRunner,
	endings: Endings,
	attributes: JobAttributes | undefined
): JobContext {
	return {
		jobId,
		queue: queueName,
		attempt: helpers.job.attempts,
		maxAttempts: helpers.job.max_attempts,
		span,
		helpers,
		signal: attempt.signal,
		createJob: async (...args) => {
			attempt.assertActive()
			return runtime.createJob(...args)
		},
		createJobs: async (...args) => {
			attempt.assertActive()
			return runtime.createJobs(...args)
		},
		cron,
		continue: createContinue(
			helpers,
			runtime,
			span,
			attempt,
			progress,
			endings
		),
		progress: {
			get: progress.get,
			set: async (value) => {
				attempt.assertActive()
				return progress.set(value)
			},
			flush: async () => {
				attempt.assertActive()
				return progress.flush()
			}
		} as JobContext['progress'],
		logger: jobLogger(hooks, {
			queue: queueName,
			jobId,
			attempt: helpers.job.attempts,
			span,
			attributes
		}),
		step: createStepRunner({
			store: createPgStepStore({
				helpers,
				schema: runtime.schema,
				jobId,
				rawPayload: envelope ?? EMPTY_ENVELOPE
			}),
			span,
			assertActive: attempt.assertActive,
			waits: createWaitBackend(helpers, runtime, attempt, endings)
		})
	}
}

function createContinue(
	helpers: JobHelpers,
	runtime: TaskListRuntime,
	span: JobSpan,
	attempt: Attempt,
	progress: ProgressRunner,
	endings: Endings
): JobContext['continue'] {
	let called = false
	return async (options) => {
		attempt.assertActive()
		if (called) throw new Error('ctx.continue() was already called')
		called = true
		const runAt = parseContinueRunAt(options)
		const traceparent = resolveValidTraceparent(runtime.otel)
		const id = await endings.run(async () => {
			if (endings.current())
				throw new Error(
					'ctx.continue() cannot run after a wait suspended this run; do not catch its rejection'
				)
			// The continuation receives the latest value, so a lagging write does not matter.
			const closing = progress.closeFast(false)
			if (closing) await closing.catch(() => {})
			const jobId = await continueJob(
				helpers,
				runtime.schema,
				runAt,
				traceparent,
				runtime.jobOutcomes === true,
				progress.get()
			)
			endings.end({ kind: 'continued', jobId })
			return jobId
		})
		if (runtime.otel)
			span.setAttributes({
				'graphile.continued': true,
				'graphile.continuation_job_id': id
			})
		throw new JobContinuedSignal()
	}
}

// Keeps one huge error from flooding the log; hooks get the full message.
const LOGGED_ERROR_MESSAGE_LIMIT = 500

/** Resolves to the run's wire output for waiting parents, if the queue has one. */
type TaskExecutorFn = (
	ctx: JobContext,
	cleanPayload: unknown
) => Promise<JsonValue | undefined>

type ExecuteTaskOptions = {
	queueName: string
	helpers: JobHelpers
	payload: unknown
	operation: 'process' | 'init'
	executor: TaskExecutorFn
	extraAttributes?: Record<string, string | number>
	runtime: TaskListRuntime
	timeout: number | undefined
	progressSchema?: ZodParserSchema | undefined
	/** The queue's own `onPermanentFailure`; init runs have none. */
	onPermanentFailure?: QueueFailureHandler<unknown> | undefined
	retryDelays?: readonly number[] | undefined
}

function isNonRetriable(error: unknown): boolean {
	return error instanceof NonRetriableError
}

function failureReason(error: unknown): PermanentFailureReason {
	if (isNonRetriable(error)) return 'non_retriable'
	return error instanceof JobTimeoutError ? 'timeout' : 'error'
}

async function executeTask(options: ExecuteTaskOptions) {
	const {
		queueName,
		helpers,
		payload,
		operation,
		executor,
		extraAttributes,
		runtime,
		timeout,
		progressSchema,
		retryDelays
	} = options
	const jobId = String(helpers.job.id)
	const envelope = isPayloadEnvelope(payload) ? payload : undefined
	const { link, cleanPayload } = envelope
		? extractProducerLinkFromEnvelope(envelope)
		: { link: null, cleanPayload: undefined }
	const cron = envelope ? extractCronMetaFromEnvelope(envelope) : undefined
	const hasOtel = Boolean(runtime.otel)
	const statusCodes = hasOtel ? otelStatusCodes(runtime.otel) : undefined
	const attributes = resolveJobAttributes(
		runtime.hooks,
		queueName,
		cleanPayload
	)
	const ready = runtime.heartbeatReady?.()
	if (ready) await ready
	const running: RunningJob = {
		event: {
			queue: queueName,
			jobId,
			operation,
			attempts: helpers.job.attempts,
			maxAttempts: helpers.job.max_attempts,
			payload: cleanPayload
		},
		hook: options.onPermanentFailure,
		reported: false
	}

	const suspended = await withActiveSpan(
		'graphile-worker',
		hasOtel ? `job: ${queueName}` : '',
		link ? { kind: 'consumer', links: [link] } : { kind: 'consumer' },
		async (span) => {
			const startTime = Date.now()
			// Hand-built helpers (tests, adapters) may leave run_at out.
			const runAt = helpers.job.run_at as Date | string | undefined
			const waitMs = runAt
				? Math.max(
						0,
						startTime -
							(runAt instanceof Date
								? runAt.getTime()
								: new Date(runAt).getTime())
					)
				: 0
			runtime.running?.set(jobId, running)

			if (hasOtel) {
				span.setAttributes({
					'messaging.system': 'graphile-worker',
					'messaging.destination.name': queueName,
					'messaging.message.id': jobId,
					'messaging.operation': operation,
					'graphile.queue': queueName,
					'graphile.job_id': jobId,
					'graphile.task_identifier': helpers.job.task_identifier,
					'graphile.attempts': helpers.job.attempts,
					'graphile.max_attempts': helpers.job.max_attempts,
					'graphile.wait_ms': waitMs,
					...extraAttributes,
					...attributes
				})

				if (link) {
					span.setAttribute('messaging.producer.trace_id', link.context.traceId)
					span.setAttribute('messaging.producer.span_id', link.context.spanId)
				}
			}

			const attempt = createAttempt(helpers.abortSignal, timeout)
			const progress = createProgressRunner({
				initial: envelope?.progress,
				schema: progressSchema,
				write: (value) => writeProgress(helpers, runtime.schema, jobId, value)
			})
			const endings = createEndings()
			const ctx = createJobContext(
				jobId,
				queueName,
				span,
				helpers,
				runtime.hooks,
				runtime,
				cron,
				envelope,
				attempt,
				progress,
				endings,
				attributes
			)
			// Set by the wait that enqueued this job: report its final state to the parent.
			const waited = envelope?.waited === true
			let status: 'success' | 'failed' = 'success'
			let errorType: string | undefined
			let errorMessage: string | undefined
			let permanent = false
			let continued = false
			let suspended: JobSuspendedSignal | undefined
			let retryAt: Date | undefined
			// Graphile completes a job in a batch after the task returns and sends no
			// notification when its lane frees, so the lane's next job would wait a poll.
			// Completing it here frees the lane before the worker fetches again.
			const lane = helpers.job.job_queue_id != null
			const settle = (
				settled: ChildReport,
				row: Parameters<typeof settleLockedJob>[2]['row']
			): Promise<boolean> | boolean => {
				// Otherwise Graphile completes or fails the job itself.
				if (
					!runtime.jobOutcomes &&
					!waited &&
					row !== 'exhaust' &&
					!(lane && row === 'delete' && settled.ok)
				)
					return true
				const outcome = settled.ok
					? { state: 'completed' as const }
					: { state: 'failed' as const, error: settled.error.message }
				return settleLockedJob(helpers, runtime.schema, {
					outcome: runtime.jobOutcomes ? outcome : undefined,
					report: waited ? settled : undefined,
					row
				})
			}

			try {
				if (!envelope) assertPayloadEnvelope(payload)
				let output: JsonValue | undefined
				try {
					output = await attempt.run(executor(ctx, cleanPayload), (error) => {
						const logAttrs: LogAttributes = {
							event: 'job.timed_out_handler_settled',
							queue: queueName,
							job_id: jobId,
							attempt: helpers.job.attempts,
							duration_ms: Date.now() - startTime
						}
						if (error !== undefined) {
							const message =
								error instanceof Error ? error.message : String(error)
							logAttrs.error_message = message.slice(
								0,
								LOGGED_ERROR_MESSAGE_LIMIT
							)
						}
						ctx.logger.warn('job.timed_out_handler_settled', logAttrs)
					})
				} catch (error) {
					// A committed ending decides the run, even against a timeout or an error
					// the handler threw after catching its signal.
					const settledEnding = endings.settled()
					const resolvedEnding =
						settledEnding instanceof Promise
							? await settledEnding
							: settledEnding
					if (!resolvedEnding) throw error
					// The signal itself, or a timeout that raced the ending, is not news.
					const isEndingOrRace =
						error instanceof JobContinuedSignal ||
						error instanceof JobSuspendedSignal ||
						error instanceof JobTimeoutError
					if (!isEndingOrRace)
						ctx.logger.warn('job.error_after_ending', {
							event: 'job.error_after_ending',
							job_id: jobId,
							error_message: String(error).slice(0, LOGGED_ERROR_MESSAGE_LIMIT)
						})
				}
				// Also when the handler caught its signal: the ending is already committed.
				const maybeEnding = endings.settled()
				const ending =
					maybeEnding instanceof Promise ? await maybeEnding : maybeEnding
				continued = ending?.kind === 'continued'
				if (ending?.kind === 'waiting') {
					suspended = new JobSuspendedSignal(ending.waitId)
					// The job keeps its row, so the resumed run reads the latest value.
					const closing = progress.closeFast(true)
					if (closing) await closing.catch(() => {})
					if (hasOtel) {
						span.setAttributes({ 'graphile.waiting': true })
						span.setStatus({ code: statusCodes!.OK })
					}
					return suspended
				}
				// Graphile deletes completed jobs, progress included.
				const closing = progress.closeFast(false)
				if (closing) await closing.catch(() => {})
				// Like a checkpoint, a completion that cannot be recorded fails the attempt.
				if (!continued) {
					const settled = settle(
						output === undefined ? { ok: true } : { ok: true, output },
						'delete'
					)
					if (settled instanceof Promise ? !(await settled) : !settled)
						throw new StepPersistenceError(jobId)
				}

				const durationMs = Date.now() - startTime
				if (hasOtel) {
					span.setAttributes({ 'graphile.duration_ms': durationMs })
					span.setStatus({ code: statusCodes!.OK })
				}

				if (runtime.completedJobs.enabled !== false) {
					runtime.completedJobs.add({
						id: jobId,
						queue: queueName,
						payload: cleanPayload,
						status: 'completed',
						attempts: helpers.job.attempts,
						maxAttempts: helpers.job.max_attempts,
						createdAt: helpers.job.created_at.toISOString(),
						completedAt: new Date().toISOString(),
						durationMs,
						error: null
					})
				}
			} catch (error) {
				status = 'failed'
				// Retries read the latest progress, such as a retry budget.
				const closing = progress.closeFast(true)
				if (closing)
					await closing.catch((progressError: unknown) => {
						ctx.logger.warn('job.progress.write_failed', {
							event: 'job.progress.write_failed',
							job_id: jobId,
							error_message: String(progressError).slice(
								0,
								LOGGED_ERROR_MESSAGE_LIMIT
							)
						})
					})
				const durationMs = Date.now() - startTime
				// RetryAtError only carries scheduling; report what actually went wrong.
				const reported =
					error instanceof RetryAtError && error.cause !== undefined
						? error.cause
						: error
				errorMessage =
					reported instanceof Error ? reported.message : String(reported)
				errorType = reported instanceof Error ? reported.name : 'Unknown'

				if (hasOtel) {
					span.setStatus({ code: statusCodes!.ERROR, message: errorMessage })
					span.recordException(
						reported instanceof Error ? reported : new Error(String(reported))
					)
					span.setAttributes({
						'graphile.duration_ms': durationMs,
						'error.type': errorType
					})
				}

				permanent =
					isNonRetriable(error) ||
					helpers.job.attempts >= helpers.job.max_attempts

				if (permanent) {
					if (!running.reported) {
						running.reported = true
						await reportPermanentFailure(
							runtime.hooks,
							options.onPermanentFailure,
							{
								...running.event,
								reason: failureReason(error),
								error: reported
							}
						)
					}
					if (runtime.completedJobs.enabled !== false) {
						runtime.completedJobs.add({
							id: jobId,
							queue: queueName,
							payload: cleanPayload,
							status: 'failed',
							attempts: helpers.job.attempts,
							maxAttempts: helpers.job.max_attempts,
							createdAt: helpers.job.created_at.toISOString(),
							completedAt: new Date().toISOString(),
							durationMs,
							error: errorMessage
						})
					}
				}

				const failure: ChildReport = {
					ok: false,
					error: { name: errorType, message: errorMessage }
				}

				if (!permanent && error instanceof RetryAtError)
					retryAt = await scheduleRetry(helpers, runtime.schema, error.runAt)
				else if (!permanent) {
					const delay = retryDelayAfter(retryDelays, helpers.job.attempts)
					// Without the shift Graphile's own backoff applies, so a failed write only logs.
					if (delay !== undefined)
						retryAt = await scheduleRetry(
							helpers,
							runtime.schema,
							new Date(Date.now() + delay)
						).catch((scheduleError: unknown) => {
							ctx.logger.warn('job.retry_delay.failed', {
								event: 'job.retry_delay.failed',
								job_id: jobId,
								error: String(scheduleError)
							})
							return undefined
						})
				}

				// Retention must hold, like a checkpoint; throwing the original error then lets
				// Graphile record it and release the lock.
				const retain =
					isNonRetriable(error) && runtime.permanentFailure !== 'discard'
				if (retain) {
					if (!(await settle(failure, 'exhaust')))
						throw new StepPersistenceError(jobId)
					throw error
				}

				// The job row stays (or Graphile deletes it on discard), so these writes are
				// best effort; the wait sweep reports a failed child whose report was lost.
				if (permanent)
					await Promise.resolve(
						settle(failure, isNonRetriable(error) ? 'delete' : 'keep')
					).catch((recordError) =>
						ctx.logger.error('job.outcome.failed', {
							queue: queueName,
							job_id: jobId,
							error: String(recordError)
						})
					)
				// Discard: acknowledge, so Graphile deletes the job.
				if (isNonRetriable(error)) return
				throw error
			} finally {
				attempt.dispose()
				if (runtime.running?.get(jobId) === running)
					runtime.running.delete(jobId)
				const durationMs = Date.now() - startTime
				const permanentlyFailed = status === 'failed' && permanent
				if (runtime.hooks.onJobFinished) {
					await observe(runtime.hooks.onJobFinished, {
						queue: queueName,
						status,
						durationMs,
						permanentlyFailed,
						jobId,
						operation,
						attempt: helpers.job.attempts,
						maxAttempts: helpers.job.max_attempts,
						waitMs,
						...(attributes ? { attributes } : {}),
						errorType,
						errorMessage,
						...(retryAt ? { retryAt } : {}),
						...(continued ? { continued } : {}),
						...(suspended ? { waiting: true } : {})
					})
				}
				const level = status === 'success' ? 'info' : 'error'
				ctx.logger[level]('job.completed', {
					event: 'job.completed',
					queue: queueName,
					job_id: jobId,
					operation,
					attempt: helpers.job.attempts,
					max_attempts: helpers.job.max_attempts,
					duration_ms: durationMs,
					wait_ms: waitMs,
					status,
					...(continued ? { continued } : {}),
					...(suspended ? { waiting: true } : {}),
					...(retryAt ? { retry_at: retryAt.toISOString() } : {}),
					...(errorType ? { error_type: errorType } : {}),
					...(errorMessage === undefined
						? {}
						: {
								error_message: errorMessage.slice(0, LOGGED_ERROR_MESSAGE_LIMIT)
							})
				})
			}
		},
		runtime.otel
	)
	// Graphile's failure update unlocks the job and its lane and keeps the row, where a
	// successful return would delete it.
	if (suspended) throw suspended
	// Only needed when Graphile's localQueue is active (its fetch timer may be sleeping);
	// direct workers immediately call doNext() after this task returns.
	if (helpers.job.job_queue_id != null && runtime.nudge) runtime.nudge()
}

export function buildTaskList<TQueues extends readonly AnyQueueContract[]>(
	queues: readonly NormalizedQueue[],
	runtime: TaskListRuntime<TQueues>
): TaskList {
	const taskList: TaskList = Object.create(null)
	const erasedRuntime = runtime as unknown as TaskListRuntime

	for (const queue of queues) {
		const q = queue
		const timeout =
			q.timeout === false ? undefined : (q.timeout ?? runtime.defaultTimeout)
		const progressSchema = q.progressSchema as ZodParserSchema | undefined
		if (q.initFn) {
			const initFn = q.initFn
			const processingTaskName = q.name
			const cronInitTaskName = `${q.name}${CRON_INIT_SUFFIX}`
			const initExtraAttributes = {
				'graphile.target_queue': processingTaskName
			}
			const initExecutor: TaskExecutorFn = async (ctx) => {
				const items = await initFn(ctx)

				ctx.logger.info('Init function returned items', {
					count: items.length
				})
				ctx.span.setAttribute('graphile.init_items_count', items.length)

				if (items.length > 0) {
					const jobIds = await ctx.createJobs(
						processingTaskName,
						items,
						q.spread === undefined
							? { validateOnEnqueue: true }
							: { validateOnEnqueue: true, spread: q.spread }
					)
					ctx.logger.info('Enqueued items for processing', {
						jobCount: jobIds.length
					})
				}
				// Initializers are never waited on, so they have no output.
				return undefined
			}
			const processExecutor: TaskExecutorFn = async (ctx, cleanPayload) => {
				const parsed = parseQueuePayloadSyncOrAsync(q, cleanPayload)
				const validatedPayload =
					parsed instanceof Promise ? await parsed : parsed
				const result = await q.processFn(validatedPayload, ctx)
				return q.outputSchema ? encodeQueueOutput(q, result) : undefined
			}

			taskList[cronInitTaskName] = (payload, helpers) =>
				executeTask({
					queueName: cronInitTaskName,
					helpers,
					payload,
					operation: 'init',
					extraAttributes: initExtraAttributes,
					runtime: erasedRuntime,
					timeout,
					executor: initExecutor
				})

			taskList[processingTaskName] = (payload, helpers) =>
				executeTask({
					queueName: processingTaskName,
					helpers,
					payload,
					operation: 'process',
					runtime: erasedRuntime,
					timeout,
					progressSchema,
					onPermanentFailure: q.onPermanentFailure,
					retryDelays: q.retryDelays,
					executor: processExecutor
				})
		} else {
			const hasInput = q.inputSchema !== undefined
			const hasOutput = q.outputSchema !== undefined
			const processExecutor: TaskExecutorFn = async (ctx, cleanPayload) => {
				let validatedPayload: unknown
				if (hasInput) {
					const parsed = parseQueuePayloadSyncOrAsync(q, cleanPayload)
					validatedPayload = parsed instanceof Promise ? await parsed : parsed
				}
				const result = await q.processFn(validatedPayload, ctx)
				return hasOutput ? encodeQueueOutput(q, result) : undefined
			}

			taskList[q.name] = (payload, helpers) =>
				executeTask({
					queueName: q.name,
					helpers,
					payload,
					operation: 'process',
					runtime: erasedRuntime,
					timeout,
					progressSchema,
					onPermanentFailure: q.onPermanentFailure,
					retryDelays: q.retryDelays,
					executor: processExecutor
				})
		}
	}

	return taskList
}

function cronMatches(
	cron: AnyQueueContract['cron']
): Array<string | CronMatcher> {
	if (cron === undefined) return []
	if (typeof cron === 'string' || typeof cron === 'function') return [cron]
	return [...cron]
}

export function buildCronItems(
	queues: readonly AnyQueueContract[],
	defaultMaxAttempts = DEFAULT_GRAPHILE_JOB_MAX_ATTEMPTS
): CronItem[] {
	const cronItems: CronItem[] = []

	for (const queue of queues) {
		const q = queue
		if (!q.cron) continue

		const taskName =
			getQueueType(q) === 'cron-init' ? `${q.name}${CRON_INIT_SUFFIX}` : q.name
		const matches = cronMatches(q.cron)
		const options = q.cronOptions
		resolveEnqueueSpec(q, undefined, defaultMaxAttempts, true)

		for (const [index, match] of matches.entries()) {
			const identifier =
				matches.length > 1
					? `${options?.identifier ?? taskName}:${index}`
					: (options?.identifier ?? taskName)

			cronItems.push({
				task: taskName,
				match,
				payload: wrapEnvelope(undefined),
				identifier,
				options: compact({
					maxAttempts:
						options?.maxAttempts ?? q.maxAttempts ?? defaultMaxAttempts,
					backfillPeriod: options?.backfillPeriod,
					queueName:
						options?.queueName ??
						resolveSerialQueueName(q.serial, q.name, isCronQueue(q)),
					priority: options?.priority ?? q.priority,
					jobKey: options?.jobKey,
					jobKeyMode: options?.jobKeyMode
				})
			})
		}
	}

	const identifiers = new Set<string>()
	for (const item of cronItems) {
		if (identifiers.has(item.identifier!))
			throw new Error(`Duplicate cron identifier: ${item.identifier}`)
		identifiers.add(item.identifier!)
	}
	return cronItems
}

/** `30s`, `2m`, `1500ms`: durations the startup log lists. */
function formatDuration(ms: number): string {
	if (ms % 1000) return `${ms}ms`
	const seconds = ms / 1000
	if (seconds < 60) return `${seconds}s`
	return seconds % 60 ? `${seconds}s` : `${seconds / 60}m`
}

/** `30s`, `1.5m`: the timeouts the startup log lists. */
function formatTimeout(ms: number | undefined): string {
	return ms === undefined ? 'no timeout' : `timeout ${formatDuration(ms)}`
}

export function logRegisteredQueues(
	queues: readonly AnyQueueContract[],
	logger: JobLogger,
	defaultTimeout?: number
): void {
	if (queues.length === 0) {
		logger.info('No queues registered')
		return
	}

	logger.info('Registered queues:')
	for (const queue of queues) {
		const q = queue
		const type = getQueueType(q)
		const timeout = formatTimeout(
			q.timeout === false ? undefined : (q.timeout ?? defaultTimeout)
		)
		if (type === 'cron-init') {
			const spread =
				q.spread === undefined
					? ''
					: `, spread ${typeof q.spread === 'string' ? q.spread : formatDuration(q.spread)}`
			logger.info(
				`  - ${q.name}${CRON_INIT_SUFFIX} (cron-init: ${formatCronSchedule(q.cron)}${spread}, ${timeout})`
			)
			logger.info(`  - ${q.name} (processor, ${timeout})`)
		} else if (type === 'cron') {
			logger.info(
				`  - ${q.name} (cron: ${formatCronSchedule(q.cron)}, ${timeout})`
			)
		} else {
			logger.info(`  - ${q.name} (regular, ${timeout})`)
		}
	}
}

export const DEFAULT_CONCURRENCY = 10
/**
 * New jobs arrive by notification and a lane's next job is fetched when the previous one
 * finishes, so the poll only bounds how late a scheduled job or retry starts.
 */
export const DEFAULT_POLL_INTERVAL = 1000
/** Below Graphile's 4-hour reclaim, after which a live job can run a second time. */
export const DEFAULT_TIMEOUT = 230 * 60_000
/** Inside the 30 seconds Kubernetes and most platforms give a stopping process. */
export const DEFAULT_SHUTDOWN_GRACE = 25_000

export type GraphileRunnerOverrides = Omit<
	Partial<RunnerOptions>,
	| 'pgPool'
	| 'schema'
	| 'taskList'
	| 'parsedCronItems'
	| 'crontab'
	| 'crontabFile'
	| 'connectionString'
	| 'taskDirectory'
	| 'noHandleSignals'
	| 'concurrency'
	| 'pollInterval'
>

/**
 * graphile-worker's default (-1) completes/fails jobs fire-and-forget, so stop()
 * and runOnce() can resolve before the job row is updated. Batching (even with
 * no delay) is flushed during shutdown. Caller presets still take precedence.
 */
function withDurableCompletion(
	graphile: GraphileRunnerOverrides | undefined,
	localQueueSize?: number,
	shutdownGrace?: number
) {
	return {
		...graphile,
		preset: {
			extends: [
				{
					worker: {
						completeJobBatchDelay: 0,
						failJobBatchDelay: 0,
						...(localQueueSize === undefined
							? {}
							: { localQueue: { size: localQueueSize } }),
						...(shutdownGrace === undefined
							? {}
							: { gracefulShutdownAbortTimeout: shutdownGrace })
					}
				},
				...(graphile?.preset ? [graphile.preset] : [])
			]
		}
	}
}

/**
 * Graphile's fetch locks every available lane with `FOR UPDATE SKIP LOCKED`, and every
 * worker on the database wakes on each insert. One that locked a lane for its own fetch
 * hides the lane's job from the others until its next poll; fetching once more just after
 * the notification finds it. Bursts coalesce onto one active timer per runner so a wave
 * of inserts cannot pile up timers or leak past stop().
 */
function createSecondLook(delayMs: number | undefined) {
	if (delayMs === undefined) return undefined
	let timer: ReturnType<typeof setTimeout> | undefined
	let pool: WorkerPool | undefined
	let scheduledAt = 0
	let lastNotifyAt = 0
	const fire = () => {
		timer = undefined
		if (!pool?._active || pool._shuttingDown) return
		const now = Date.now()
		const latest = lastNotifyAt
		const prevScheduled = scheduledAt
		pool.nudge(1)
		// If newer notifications arrived after this timer was armed, schedule one trailing check.
		if (latest > prevScheduled) {
			const remaining = Math.max(0, latest + delayMs - now)
			scheduledAt = now
			lastNotifyAt = now
			timer = setTimeout(fire, remaining)
			timer.unref()
		}
	}
	return {
		listener({
			workerPool,
			message
		}: WorkerEventMap['pool:listen:notification']) {
			if (message.channel !== 'jobs:insert') return
			const now = Date.now()
			pool = workerPool
			lastNotifyAt = now
			if (timer) return
			scheduledAt = now
			timer = setTimeout(fire, delayMs)
			timer.unref()
		},
		cancel() {
			clearTimeout(timer)
			timer = undefined
			pool = undefined
		}
	}
}

/** How long handlers have after `shutdownGrace` aborts their signal to reject before a forced shutdown. */
const FORCE_AFTER_ABORT = 500

/** One Graphile worker pool and its maintenance; `stop()` can be called more than once. */
export type BetterRunner = { promise: Promise<void>; stop(): Promise<void> }

export async function startRunner(options: {
	pgPool: Pool
	schema: string
	taskList: TaskList
	cronItems: CronItem[]
	concurrency: number
	pollInterval: number
	noHandleSignals: boolean
	graphile?: GraphileRunnerOverrides | undefined
	/** Fetch and lock up to `concurrency + prefetch` jobs at once (Graphile's local queue). */
	prefetch?: number | undefined
	/**
	 * Starts maintenance for the pool id Graphile stores in locked_by, before any job is
	 * claimed. It is stopped once the pool has finished, including a graceful drain.
	 */
	maintain?: ((poolId: string) => { stop(): Promise<void> }) | undefined
	/** Receives a function that makes this runner's pool fetch again, or undefined when unnecessary. */
	onNudge?: ((nudge: (() => void) | undefined) => void) | undefined
	secondLookOnNotify?: number | undefined
	/** Names the pool runner in a `WorkerStoppedError`. */
	runnerName?: string | undefined
	/**
	 * After `stop()`, abort job signals at this many ms and force the shutdown (fail and
	 * unlock the jobs still running) `FORCE_AFTER_ABORT` ms later.
	 */
	shutdownGrace?: number | undefined
	/** Runs after a forced shutdown failed the jobs still running; `stop()` awaits it. */
	onForcedShutdown?: (() => Promise<void>) | undefined
}): Promise<BetterRunner> {
	const parsedCronItems =
		options.cronItems.length > 0 ? parseCronItems(options.cronItems) : undefined
	const { maintain, graphile } = options
	// An emitter nested in a preset's `extends` is not found here and gets replaced.
	const events =
		graphile?.events ??
		graphile?.preset?.worker?.events ??
		(new EventEmitter() as WorkerEvents)
	let maintenance: { stop(): Promise<void> } | undefined
	const stopMaintenance = async () => {
		await maintenance?.stop()
	}
	let workerPool: WorkerPool | undefined
	const onCreate = (event: WorkerEventMap['pool:create']) => {
		const pool = event.workerPool
		workerPool = pool
		maintenance = maintain?.(pool.id)
		// Direct workers call doNext() synchronously after a task returns; only Graphile's
		// localQueue can be sleeping on its fetchTimer and benefit from an explicit nudge.
		const localQueueSize = event.ctx.resolvedPreset.worker.localQueue?.size ?? 0
		options.onNudge?.(
			localQueueSize >= 1
				? () => {
						setTimeout(() => {
							if (pool._active && !pool._shuttingDown) pool.nudge(1)
						}, 0).unref()
					}
				: undefined
		)
	}
	events.on('pool:create', onCreate)
	const secondLook = createSecondLook(options.secondLookOnNotify)
	if (secondLook) events.on('pool:listen:notification', secondLook.listener)
	// Graphile shuts its pool down on errors it cannot recover from (a failed job
	// completion, a local queue that cannot return its jobs) and then resolves the
	// runner's promise as if it had been asked to stop.
	let cause: Error | undefined
	const onFatalError = ({ error }: WorkerEventMap['pool:fatalError']) => {
		cause ??= error instanceof Error ? error : new Error(String(error))
	}
	const onShutdown = ({
		message
	}: WorkerEventMap['pool:gracefulShutdown' | 'pool:forcefulShutdown']) => {
		cause ??= new Error(message)
	}
	const detach = () => {
		if (secondLook) {
			secondLook.cancel()
			events.off('pool:listen:notification', secondLook.listener)
		}
		events.off('pool:fatalError', onFatalError)
		events.off('pool:gracefulShutdown', onShutdown)
		events.off('pool:forcefulShutdown', onShutdown)
	}
	events.on('pool:fatalError', onFatalError)
	events.on('pool:gracefulShutdown', onShutdown)
	events.on('pool:forcefulShutdown', onShutdown)

	let runner: Runner
	try {
		runner = await run(
			compact({
				...withDurableCompletion(
					graphile,
					options.prefetch === undefined
						? undefined
						: options.concurrency + options.prefetch,
					options.shutdownGrace
				),
				events,
				pgPool: options.pgPool,
				schema: options.schema,
				taskList: options.taskList,
				parsedCronItems,
				noHandleSignals: options.noHandleSignals,
				concurrency: options.concurrency,
				pollInterval: options.pollInterval
			})
		)
	} catch (error) {
		detach()
		await stopMaintenance()
		throw error
	} finally {
		// run() emits pool:create synchronously before it resolves.
		events.off('pool:create', onCreate)
	}
	let requested = false
	const promise = runner.promise
		.finally(detach)
		.finally(stopMaintenance)
		.then(() => {
			if (!requested)
				throw new WorkerStoppedError(options.runnerName, { cause })
		})
	const ended = promise.then(
		() => {},
		() => {}
	)
	let stopping: Promise<void> | undefined
	const forceAfter = (grace: number) => {
		let forced: Promise<void> | undefined
		// Not unref'd: a handler that ignores its signal must not keep its lock past exit.
		// Graphile's runner.kill() does nothing once a graceful stop has begun.
		const timer = setTimeout(() => {
			forced = Promise.resolve(
				workerPool?.forcefulShutdown(
					`Shutdown grace of ${grace}ms ended before the job finished`
				)
			)
				.then(options.onForcedShutdown)
				.catch(() => {})
		}, grace + FORCE_AFTER_ABORT)
		void ended.then(() => clearTimeout(timer))
		return () => forced
	}
	return {
		promise,
		stop() {
			requested = true
			if (stopping) return stopping
			const forced =
				options.shutdownGrace === undefined
					? undefined
					: forceAfter(options.shutdownGrace)
			// Graphile rejects a second stop, including one that races its own shutdown;
			// either way the runner is ending, so wait for that.
			stopping = runner
				.stop()
				.then(
					() => ended,
					() => ended
				)
				.then(() => forced?.())
			return stopping
		}
	}
}

export async function runOnceTasks(options: {
	pgPool: Pool
	schema: string
	taskList: TaskList
	noHandleSignals: boolean
	graphile?: GraphileRunnerOverrides | undefined
}): Promise<void> {
	await runOnce({
		...withDurableCompletion(options.graphile),
		pgPool: options.pgPool,
		schema: options.schema,
		taskList: options.taskList,
		noHandleSignals: options.noHandleSignals
	})
}
