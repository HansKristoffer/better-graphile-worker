import { NonRetriableError } from './errors.js'
import {
	getOtel,
	getActiveTraceparent,
	parseTraceparent,
	type OtelApi,
	type ProducerLink
} from './otel.js'

export const TRACEPARENT_KEY = 'traceparent' as const
export const BGW_ENVELOPE_KEY = '__bgw' as const
export const BGW_ENVELOPE_VERSION = 2 as const
export type StepCacheEntry = { output: unknown; isVoid?: boolean }
export type StepCache = Record<string, StepCacheEntry>
type EnvelopeMetadata = {
	[BGW_ENVELOPE_KEY]: typeof BGW_ENVELOPE_VERSION
	steps?: StepCache
	progress?: unknown
	/** Set on children enqueued by a wait; their workers report the final state. */
	waited?: boolean
	_cron?: unknown
	[TRACEPARENT_KEY]?: string
}
/** Root undefined is persisted as null plus an explicit discriminator. */
export type PayloadEnvelope<T = unknown> = EnvelopeMetadata &
	(undefined extends T
		?
				| { payload: Exclude<T, undefined>; payloadUndefined?: false }
				| { payload: null; payloadUndefined: true }
		: { payload: T; payloadUndefined?: false })

export function isPlainObject(
	value: unknown
): value is Record<string, unknown> {
	if (typeof value !== 'object' || value === null || Array.isArray(value))
		return false
	const proto = Object.getPrototypeOf(value)
	return proto === Object.prototype || proto === null
}
export function isPayloadEnvelope(value: unknown): value is PayloadEnvelope {
	return (
		isPlainObject(value) &&
		value[BGW_ENVELOPE_KEY] === BGW_ENVELOPE_VERSION &&
		Object.hasOwn(value, 'payload') &&
		(value.payloadUndefined === undefined ||
			value.payloadUndefined === false ||
			(value.payloadUndefined === true && value.payload === null))
	)
}
export function assertPayloadEnvelope(
	value: unknown
): asserts value is PayloadEnvelope {
	if (!isPayloadEnvelope(value))
		throw new NonRetriableError(
			'Unsupported job payload: expected a version-2 envelope. Drain old jobs before upgrading and enqueue through the worker/client APIs.'
		)
}
/** Resolve a validated W3C traceparent once per enqueue or batch. */
export function resolveValidTraceparent(
	api: OtelApi | null = getOtel()
): string | undefined {
	if (!api) return undefined
	try {
		const traceparent = getActiveTraceparent(api)
		return traceparent && parseTraceparent(traceparent)
			? traceparent
			: undefined
	} catch {
		/* Optional tracing cannot prevent enqueue. */
		return undefined
	}
}
/** Wrap a wire input in a version-2 envelope with an optional pre-validated traceparent. */
export function wrapEnvelope<T>(
	data: T,
	traceparent?: string
): PayloadEnvelope<T>
export function wrapEnvelope(
	data: unknown,
	traceparent?: string
): PayloadEnvelope {
	if (data === undefined) {
		return traceparent
			? {
					[BGW_ENVELOPE_KEY]: BGW_ENVELOPE_VERSION,
					payload: null,
					payloadUndefined: true as const,
					[TRACEPARENT_KEY]: traceparent
				}
			: {
					[BGW_ENVELOPE_KEY]: BGW_ENVELOPE_VERSION,
					payload: null,
					payloadUndefined: true as const
				}
	}
	return traceparent
		? {
				[BGW_ENVELOPE_KEY]: BGW_ENVELOPE_VERSION,
				payload: data,
				[TRACEPARENT_KEY]: traceparent
			}
		: {
				[BGW_ENVELOPE_KEY]: BGW_ENVELOPE_VERSION,
				payload: data
			}
}
/** Every job has the same envelope, with optional W3C trace metadata. */
export function injectTraceContext<T>(
	data: T,
	api?: OtelApi | null
): PayloadEnvelope<T>
export function injectTraceContext(
	data: unknown,
	api: OtelApi | null = getOtel()
): PayloadEnvelope {
	return wrapEnvelope(data, resolveValidTraceparent(api))
}
export function extractProducerLinkFromEnvelope(payload: PayloadEnvelope): {
	link: ProducerLink | null
	cleanPayload: unknown
} {
	const parsed =
		typeof payload.traceparent === 'string'
			? parseTraceparent(payload.traceparent)
			: null
	return {
		link: parsed
			? { context: parsed, attributes: { 'link.type': 'producer' } }
			: null,
		cleanPayload: payload.payloadUndefined ? undefined : payload.payload
	}
}
export function extractProducerLink(payload: unknown): {
	link: ProducerLink | null
	cleanPayload: unknown
} {
	assertPayloadEnvelope(payload)
	return extractProducerLinkFromEnvelope(payload)
}
export function extractCronMetaFromEnvelope(
	payload: PayloadEnvelope
): { ts: Date; backfilled?: boolean } | undefined {
	if (!isPlainObject(payload._cron) || typeof payload._cron.ts !== 'string')
		return undefined
	const ts = new Date(payload._cron.ts)
	if (!Number.isFinite(ts.getTime())) return undefined
	return payload._cron.backfilled === true ? { ts, backfilled: true } : { ts }
}
export function extractCronMeta(
	payload: unknown
): { ts: Date; backfilled?: boolean } | undefined {
	if (!isPayloadEnvelope(payload)) return undefined
	return extractCronMetaFromEnvelope(payload)
}
export function extractStepCache(payload: unknown): StepCache {
	assertPayloadEnvelope(payload)
	const cache: StepCache = Object.create(null)
	if (!isPlainObject(payload.steps)) return cache
	for (const [id, entry] of Object.entries(payload.steps)) {
		if (isPlainObject(entry) && Object.hasOwn(entry, 'output'))
			cache[id] =
				entry.isVoid === true
					? { output: null, isVoid: true }
					: { output: entry.output }
	}
	return cache
}
