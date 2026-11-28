import { describe, test, expect } from 'bun:test'
import {
	createCompletedJobsStore,
	createNoopCompletedJobsStore,
	type CompletedJob
} from './completed-jobs-store.js'

function job(overrides: Partial<CompletedJob> = {}): CompletedJob {
	return {
		id: '1',
		queue: 'q',
		payload: { ok: true },
		status: 'completed',
		attempts: 1,
		maxAttempts: 4,
		createdAt: '2026-01-01T00:00:00.000Z',
		completedAt: '2026-01-01T00:00:01.000Z',
		durationMs: 10,
		error: null,
		...overrides
	}
}

describe('createCompletedJobsStore', () => {
	test('adds jobs and returns them newest first', () => {
		const store = createCompletedJobsStore()
		store.add(job({ id: '1', completedAt: '2026-01-01T00:00:01.000Z' }))
		store.add(job({ id: '2', completedAt: '2026-01-01T00:00:02.000Z' }))

		const all = store.getAll()
		expect(all.map((j) => j.id)).toEqual(['2', '1'])
	})

	test('trims to max jobs per queue', () => {
		const store = createCompletedJobsStore(2)
		store.add(job({ id: '1' }))
		store.add(job({ id: '2' }))
		store.add(job({ id: '3' }))

		expect(store.getAll()).toHaveLength(2)
		expect(store.getAll().map((j) => j.id)).toEqual(['3', '2'])
	})

	test('getStats counts completed and failed per queue', () => {
		const store = createCompletedJobsStore()
		store.add(job({ id: '1', queue: 'a', status: 'completed' }))
		store.add(job({ id: '2', queue: 'a', status: 'failed' }))
		store.add(job({ id: '3', queue: 'b', status: 'completed' }))

		expect(store.getStats()).toEqual({
			a: { completed: 1, failed: 1 },
			b: { completed: 1, failed: 0 }
		})
	})

	test('ring buffer wrap-around preserves newest-first order and accurate stats', () => {
		const store = createCompletedJobsStore(3)
		expect(store.enabled).toBe(true)
		expect(createNoopCompletedJobsStore().enabled).toBe(false)

		const statuses: CompletedJob['status'][] = [
			'failed',
			'completed',
			'failed',
			'completed',
			'completed',
			'failed',
			'completed'
		]
		for (let i = 0; i < statuses.length; i++) {
			store.add(
				job({
					id: String(i + 1),
					queue: 'ring',
					status: statuses[i]!,
					completedAt: `2026-01-01T00:00:0${i}.000Z`
				})
			)
		}
		// Last 3 added are ids 5 (completed), 6 (failed), 7 (completed).
		expect(store.getAll().map((j) => j.id)).toEqual(['7', '6', '5'])
		expect(store.getStats()).toEqual({
			ring: { completed: 2, failed: 1 }
		})
	})
})
