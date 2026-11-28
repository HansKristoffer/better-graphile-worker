import { assertInteger } from './validation.js'
export type CompletedJobStatus = 'completed' | 'failed'

export type CompletedJob = {
	id: string
	/** The Graphile task identifier; cron-init runs use `{name}_cron-init`. */
	queue: string
	payload: unknown
	status: CompletedJobStatus
	attempts: number
	maxAttempts: number
	createdAt: string
	completedAt: string
	durationMs: number
	error: string | null
}

export type CompletedJobStats = Record<
	string,
	{ completed: number; failed: number }
>

const DEFAULT_MAX_JOBS_PER_QUEUE = 50

export type CompletedJobsStore = {
	/** When false, callers may skip constructing completed-job records altogether. */
	readonly enabled?: boolean
	add(job: CompletedJob): void
	getAll(): CompletedJob[]
	getStats(): CompletedJobStats
}

type QueueRing = {
	buffer: (CompletedJob | undefined)[]
	head: number
	size: number
	completed: number
	failed: number
}

export function createCompletedJobsStore(
	maxJobsPerQueue = DEFAULT_MAX_JOBS_PER_QUEUE
): CompletedJobsStore {
	assertInteger(maxJobsPerQueue, 'maxPerQueue', 1)
	const completedJobsMap = new Map<string, QueueRing>()

	return {
		enabled: true,
		add(job) {
			let ring = completedJobsMap.get(job.queue)
			if (!ring) {
				ring = {
					buffer: new Array<CompletedJob | undefined>(maxJobsPerQueue),
					head: 0,
					size: 0,
					completed: 0,
					failed: 0
				}
				completedJobsMap.set(job.queue, ring)
			}
			if (ring.size === maxJobsPerQueue) {
				const evicted = ring.buffer[ring.head]
				if (evicted?.status === 'completed') ring.completed--
				else if (evicted?.status === 'failed') ring.failed--
			} else {
				ring.size++
			}
			ring.buffer[ring.head] = job
			ring.head = (ring.head + 1) % maxJobsPerQueue
			if (job.status === 'completed') ring.completed++
			else if (job.status === 'failed') ring.failed++
		},
		getAll() {
			const allJobs: CompletedJob[] = []
			for (const ring of completedJobsMap.values()) {
				// Emit newest first within each queue, matching the previous unshift order.
				for (let i = 0; i < ring.size; i++) {
					const index = (ring.head - 1 - i + maxJobsPerQueue) % maxJobsPerQueue
					allJobs.push(ring.buffer[index]!)
				}
			}
			allJobs.sort(
				(a, b) => Date.parse(b.completedAt) - Date.parse(a.completedAt)
			)
			return allJobs
		},
		getStats() {
			const stats: CompletedJobStats = Object.create(null)
			for (const [queueName, ring] of completedJobsMap.entries()) {
				stats[queueName] = { completed: ring.completed, failed: ring.failed }
			}
			return stats
		}
	}
}

export function createNoopCompletedJobsStore(): CompletedJobsStore {
	return {
		enabled: false,
		add() {},
		getAll() {
			return []
		},
		getStats() {
			return {}
		}
	}
}
