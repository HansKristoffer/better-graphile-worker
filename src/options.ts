type Defined<T extends object> = {
	[K in keyof T as undefined extends T[K] ? never : K]: T[K]
} & {
	[K in keyof T as undefined extends T[K] ? K : never]?: Exclude<
		T[K],
		undefined
	>
}
/** Omit absent options before crossing APIs that distinguish absence from undefined. */
export function compact<const T extends object>(value: T): Defined<T> {
	const result: Record<string, unknown> = {}
	for (const key in value) {
		if (!Object.hasOwn(value, key)) continue
		const item = (value as Record<string, unknown>)[key]
		if (item === undefined) continue
		if (key === '__proto__')
			Object.defineProperty(result, key, {
				value: item,
				enumerable: true,
				writable: true,
				configurable: true
			})
		else result[key] = item
	}
	return result as Defined<T>
}
