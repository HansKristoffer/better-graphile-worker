import { NonRetriableError } from './errors.js'
import type { ZodParserSchema } from './queue.js'

export type JsonPrimitive = string | number | boolean | null
export type JsonValue =
	| JsonPrimitive
	| readonly JsonValue[]
	| { readonly [key: string]: JsonValue }
export type JsonCompatible<T> = T extends JsonPrimitive
	? T
	: T extends readonly unknown[]
		? { [K in keyof T]: JsonCompatible<T[K]> }
		: T extends (...args: never[]) => unknown
			? never
			: T extends object
				? { [K in keyof T]: JsonCompatible<T[K]> }
				: never

export function assertInteger(
	value: number,
	label: string,
	min = 0,
	max = Number.MAX_SAFE_INTEGER
): void {
	if (!Number.isSafeInteger(value) || value < min || value > max)
		throw new RangeError(
			`${label} must be an integer between ${min} and ${max}`
		)
}

function validateJsonObject(input: object): boolean {
	const isArray = Array.isArray(input)
	if (!isArray) {
		const proto = Object.getPrototypeOf(input)
		if (proto !== Object.prototype && proto !== null)
			throw new NonRetriableError(
				'JSON values must use plain objects; encode dates and class instances explicitly'
			)
	}
	if (Object.getOwnPropertySymbols(input).length > 0)
		throw new NonRetriableError('JSON values cannot contain symbol properties')
	return isArray
}

/** Reject values JSON would silently change or omit. Root undefined is encoded separately. */
export function assertJsonValue(value: unknown, allowUndefined = false): void {
	if (value === undefined && allowUndefined) return
	if (value === null || typeof value === 'string' || typeof value === 'boolean')
		return
	if (typeof value === 'number') {
		if (Number.isFinite(value)) return
		throw new NonRetriableError(
			'Value must contain only JSON-compatible values'
		)
	}
	if (typeof value !== 'object')
		throw new NonRetriableError(
			'Value must contain only JSON-compatible values'
		)

	let ancestors: Set<object> | undefined
	const root = value
	function visit(input: unknown, depth: number): void {
		if (
			input === null ||
			typeof input === 'string' ||
			typeof input === 'boolean'
		)
			return
		if (typeof input === 'number') {
			if (Number.isFinite(input)) return
			throw new NonRetriableError(
				'Value must contain only JSON-compatible values'
			)
		}
		if (typeof input !== 'object')
			throw new NonRetriableError(
				'Value must contain only JSON-compatible values'
			)
		if (depth > 0) {
			if (input === root || ancestors?.has(input))
				throw new NonRetriableError('JSON values cannot contain cycles')
			ancestors ??= new Set<object>([root])
			ancestors.add(input)
		}
		const isArray = validateJsonObject(input)
		if (isArray) {
			const list = input as readonly unknown[]
			for (let i = 0; i < list.length; i++) visit(list[i], depth + 1)
		} else {
			const record = input as Record<string, unknown>
			for (const key in record) {
				if (Object.hasOwn(record, key)) visit(record[key], depth + 1)
			}
		}
		if (depth > 0) ancestors?.delete(input)
	}
	visit(value, 0)
}

/**
 * Validate and deep-clone a strict JSON value in one pass, matching
 * `assertJsonValue` + `JSON.parse(JSON.stringify(value))` without serializing.
 */
export function cloneJsonValue(
	value: unknown,
	allowUndefined = false
): unknown {
	if (value === undefined) {
		if (allowUndefined) return undefined
		throw new NonRetriableError(
			'Value must contain only JSON-compatible values'
		)
	}
	if (value === null || typeof value === 'string' || typeof value === 'boolean')
		return value
	if (typeof value === 'number') {
		if (Number.isFinite(value)) return value === 0 ? 0 : value
		throw new NonRetriableError(
			'Value must contain only JSON-compatible values'
		)
	}
	if (typeof value !== 'object')
		throw new NonRetriableError(
			'Value must contain only JSON-compatible values'
		)

	let ancestors: Set<object> | undefined
	const root = value
	function clone(input: unknown, depth: number): unknown {
		if (
			input === null ||
			typeof input === 'string' ||
			typeof input === 'boolean'
		)
			return input
		if (typeof input === 'number') {
			if (Number.isFinite(input)) return input === 0 ? 0 : input
			throw new NonRetriableError(
				'Value must contain only JSON-compatible values'
			)
		}
		if (typeof input !== 'object')
			throw new NonRetriableError(
				'Value must contain only JSON-compatible values'
			)
		if (depth > 0) {
			if (input === root || ancestors?.has(input))
				throw new NonRetriableError('JSON values cannot contain cycles')
			ancestors ??= new Set<object>([root])
			ancestors.add(input)
		}
		try {
			const isArray = validateJsonObject(input)
			if (isArray) {
				const list = input as readonly unknown[]
				const out = new Array<unknown>(list.length)
				for (let i = 0; i < list.length; i++) out[i] = clone(list[i], depth + 1)
				return out
			}
			const record = input as Record<string, unknown>
			const out: Record<string, unknown> = {}
			for (const key in record) {
				if (!Object.hasOwn(record, key)) continue
				const cloned = clone(record[key], depth + 1)
				if (key === '__proto__')
					Object.defineProperty(out, key, {
						value: cloned,
						enumerable: true,
						writable: true,
						configurable: true
					})
				else out[key] = cloned
			}
			return out
		} finally {
			if (depth > 0) ancestors?.delete(input)
		}
	}
	return clone(value, 0)
}

export type SchemaParseResult = ReturnType<ZodParserSchema['safeParse']>

const asyncSchemas = new WeakSet<ZodParserSchema>()

/**
 * Parse synchronously when the Zod schema has no async refinements/transforms, avoiding
 * per-item Promise allocation; falls back to `safeParseAsync` and caches async schemas.
 */
export function safeParseSchema(
	schema: ZodParserSchema,
	data: unknown
): SchemaParseResult | Promise<SchemaParseResult> {
	if (asyncSchemas.has(schema) || typeof schema.safeParse !== 'function')
		return schema.safeParseAsync(data)
	try {
		return schema.safeParse(data)
	} catch (error) {
		if (
			error instanceof Error &&
			(error.constructor?.name === '$ZodAsyncError' ||
				error.name === '$ZodAsyncError')
		) {
			asyncSchemas.add(schema)
			return schema.safeParseAsync(data)
		}
		throw error
	}
}

const DURATION_UNITS = { s: 1000, m: 60_000, h: 3_600_000, d: 86_400_000 }

/** Milliseconds from a number of milliseconds or a string such as `'2h'`. */
export function parseDuration(value: unknown, label: string): number {
	const match =
		typeof value === 'string' ? /^(\d+)([smhd])$/.exec(value) : undefined
	const ms = match
		? Number(match[1]) * DURATION_UNITS[match[2] as keyof typeof DURATION_UNITS]
		: value
	if (typeof ms !== 'number' || !Number.isSafeInteger(ms) || ms < 1)
		throw new RangeError(
			`${label} must be a positive number of milliseconds or a string such as "30m", "2h" or "7d"`
		)
	return ms
}
