import type { DescMessage } from '@bufbuild/protobuf';

import type { TouchSet } from './touch.js';

/**
 * The row keys that one commit wrote in one entity, or `'unknown'` when the
 * commit wrote rows of the entity without a list of their keys.
 */
export type ChangedKeys = ReadonlySet<string> | 'unknown';

/**
 * What one commit wrote in the entities that an `onEntitiesChange` listener
 * names, in the listener's workspace.
 *
 * The change and its key sets are read-only.
 *
 * @example
 * ```ts
 * const off = client.ws('main').onEntitiesChange([ BlockSchema ], (change) => {
 * 	const keys = change.keys(BlockSchema);
 * 	if (keys === 'unknown' || keys?.has(openBlockId)) refresh();
 * });
 * ```
 */
export interface EntitiesChange {
	readonly workspaceId: string;
	/**
	 * The names of the listed entities that the commit wrote rows of, in the
	 * order the listener names them. Never empty.
	 */
	readonly entities: readonly string[];
	/**
	 * The keys of the rows of `entity` that the commit wrote, or `undefined`
	 * when the commit wrote no row of it or the listener does not name it.
	 *
	 * Throws when `entity` is a schema that the client does not register.
	 */
	keys(entity: string | DescMessage): ChangedKeys | undefined;
}

/**
 * Per workspace, the entities a commit touched, each with a read-only view of
 * its keys or `'unknown'`. Built once per commit and shared by every listener.
 */
export type ChangedEntities = ReadonlyMap<string, ReadonlyMap<string, ChangedKeys>>;

/** Groups a commit's touched set by workspace for the entity listeners. */
export function changedEntities(touched: TouchSet): ChangedEntities {
	const out = new Map<string, Map<string, ChangedKeys>>();
	for (const { workspaceId, entity, keys } of touched.pairs()) {
		let entities = out.get(workspaceId);
		if (entities === undefined) out.set(workspaceId, entities = new Map());
		entities.set(entity, keys === undefined ? 'unknown' : new ReadonlySetView(keys));
	}
	return out;
}

/**
 * The change one listener receives, or `undefined` when the commit wrote no
 * row of the listener's entities in its workspace.
 */
export function entitiesChangeFor(
	changed: ChangedEntities,
	workspaceId: string,
	entities: ReadonlySet<string>,
	nameOf: (schema: DescMessage) => string,
): EntitiesChange | undefined {
	const inWorkspace = changed.get(workspaceId);
	if (inWorkspace === undefined) return undefined;
	let names: string[] | undefined;
	for (const entity of entities) {
		if (inWorkspace.has(entity)) (names ??= []).push(entity);
	}
	if (names === undefined) return undefined;
	return Object.freeze({
		workspaceId,
		entities: Object.freeze(names),
		keys(entity: string | DescMessage): ChangedKeys | undefined {
			const name = typeof entity === 'string' ? entity : nameOf(entity);
			return entities.has(name) ? inWorkspace.get(name) : undefined;
		},
	});
}

/**
 * A ReadonlySet over a set that the caller cannot reach, so a listener that
 * casts the type away still cannot change the touched set the watchers read.
 * It copies nothing: a commit can write thousands of keys.
 */
class ReadonlySetView<T> implements ReadonlySet<T> {
	readonly #set: ReadonlySet<T>;

	constructor(set: ReadonlySet<T>) {
		this.#set = set;
	}

	get size(): number {
		return this.#set.size;
	}

	has(value: T): boolean {
		return this.#set.has(value);
	}

	forEach(cb: (value: T, value2: T, set: ReadonlySet<T>) => void, thisArg?: unknown): void {
		this.#set.forEach((value) => cb.call(thisArg, value, value, this));
	}

	entries(): SetIterator<[T, T]> {
		return this.#set.entries();
	}

	keys(): SetIterator<T> {
		return this.#set.keys();
	}

	values(): SetIterator<T> {
		return this.#set.values();
	}

	[Symbol.iterator](): SetIterator<T> {
		return this.#set[Symbol.iterator]();
	}

	static {
		// The set methods newer than this package's lib target (union,
		// isSubsetOf, ...) are part of ReadonlySet for a consumer that compiles
		// against a newer lib, so the view forwards each one the runtime has.
		const proto = Set.prototype as unknown as Record<string, unknown>;
		for (
			const name of [
				'union',
				'intersection',
				'difference',
				'symmetricDifference',
				'isSubsetOf',
				'isSupersetOf',
				'isDisjointFrom',
			]
		) {
			const method = proto[name];
			if (typeof method !== 'function') continue;
			Object.defineProperty(ReadonlySetView.prototype, name, {
				configurable: true,
				writable: true,
				value(this: ReadonlySetView<unknown>, ...args: unknown[]) {
					return (method as (...a: unknown[]) => unknown).apply(this.#set, args);
				},
			});
		}
	}
}
