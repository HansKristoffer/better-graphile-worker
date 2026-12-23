import { JOB_KEY_RACE_RERUNS } from './enqueue-sql.js'
import { EnqueueCountError, EnqueueSkippedError } from './errors.js'
import type { PreparedJob } from './types.js'

/**
 * Anything that runs a raw statement and resolves to its rows: a Prisma 7 client or
 * interactive transaction, or your own seam over one. The rows are checked at runtime.
 */
export type RawQueryClient = {
	$queryRawUnsafe(
		query: string,
		...values: PreparedJob['values']
	): PromiseLike<unknown>
}

const ID_ROW = { id: { codecId: 'pg/text@1', nullable: true } } as const

/** The part of a Prisma 8 transaction that runs a raw statement. */
export type RawSqlClient = {
	readonly raw: {
		readonly sql: (
			strings: TemplateStringsArray,
			...values: (string | number | boolean)[]
		) => {
			returnsRow(columns: {
				readonly id: { readonly codecId: 'pg/text@1'; readonly nullable: true }
			}): { build(): unknown }
		}
	}
	query(plan: unknown): PromiseLike<unknown>
}

/** What a prepared job runs in: a Prisma 7 or 8 transaction, or your own `RawQueryClient`. */
export type TransactionClient = RawQueryClient | RawSqlClient

export type EnqueueInTransactionOptions = {
	/**
	 * Throw `EnqueueSkippedError` instead of enqueueing nothing when `shouldSkipEnqueue()`
	 * applied, so a transaction that depends on its job rolls back without it.
	 */
	required?: boolean | undefined
}

/**
 * `$1` text as the arguments of a template tag. A null becomes a literal: Prisma 8 refuses
 * a bare null, and the cast on every placeholder in our statements still types it.
 */
function toTemplate({ text, values }: PreparedJob) {
	const strings: string[] = []
	const bound: (string | number | boolean)[] = []
	let sql = ''
	let end = 0
	for (const match of text.matchAll(/\$(\d+)/g)) {
		const value = values[Number(match[1]) - 1]
		if (value === undefined)
			throw new TypeError(`Prepared statement has no value for ${match[0]}`)
		sql += text.slice(end, match.index)
		end = match.index + match[0].length
		if (value === null) sql += 'NULL'
		else {
			strings.push(sql)
			bound.push(value)
			sql = ''
		}
	}
	strings.push(sql + text.slice(end))
	return { strings: Object.assign(strings, { raw: strings }), bound }
}

const isRawQueryClient = (tx: TransactionClient): tx is RawQueryClient =>
	typeof (tx as Partial<RawQueryClient>).$queryRawUnsafe === 'function'

/** Builds a new query per run, because a Prisma 8 result can be read only once. */
function runStatement(
	tx: TransactionClient,
	prepared: PreparedJob
): PromiseLike<unknown> {
	// Checked first, so a custom seam always runs through its own method. Read, not `in`:
	// clients and test doubles can be proxies without a `has` trap.
	if (isRawQueryClient(tx))
		return tx.$queryRawUnsafe(prepared.text, ...prepared.values)
	if (typeof tx.raw?.sql !== 'function' || typeof tx.query !== 'function')
		throw new TypeError(
			`Enqueue of "${prepared.queue}" needs a Prisma transaction or a client with $queryRawUnsafe`
		)
	const { strings, bound } = toTemplate(prepared)
	return tx.query(
		tx.raw
			.sql(strings, ...bound)
			.returnsRow(ID_ROW)
			.build()
	)
}

function jobIds(queue: string, rows: unknown): (string | null)[] {
	if (Array.isArray(rows))
		return rows.map((row: unknown) => {
			const id =
				typeof row === 'object' && row
					? (row as { id?: unknown }).id
					: undefined
			if (typeof id === 'string' || id === null) return id
			throw new TypeError(
				`Enqueue of "${queue}" expected every row to have a text or null "id"`
			)
		})
	throw new TypeError(
		`Enqueue of "${queue}" expected the transaction to resolve to an array of rows`
	)
}

/**
 * Run a `prepareJob` / `prepareJobs` statement in your transaction (a Prisma 7 or 8 `tx`, or
 * any `RawQueryClient`), so the jobs commit or roll back with its other writes. Returns the
 * job ids in input order. A single job that lost a `jobKey` race is rerun; otherwise it
 * throws `EnqueueCountError`, which rolls the transaction back, when Graphile created fewer
 * jobs than prepared.
 */
export async function runPreparedJob(
	tx: TransactionClient,
	prepared: PreparedJob,
	options?: EnqueueInTransactionOptions
): Promise<string[]> {
	if (prepared.skipped && options?.required)
		throw new EnqueueSkippedError(prepared.queue)
	if (prepared.count === 0) return []
	for (let run = 0; ; run++) {
		const ids = jobIds(prepared.queue, await runStatement(tx, prepared)).filter(
			(id) => id !== null
		)
		if (ids.length === prepared.count) return ids
		// A single job that returned no id inserted nothing, so it can run again in the same
		// transaction. A short batch already inserted its other jobs.
		if (prepared.count !== 1 || run === JOB_KEY_RACE_RERUNS)
			throw new EnqueueCountError(prepared.queue, prepared.count, ids.length)
	}
}
