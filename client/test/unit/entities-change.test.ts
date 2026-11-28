import { afterEach, describe, expect, it, vi } from 'vitest';

import { SyncClient } from '../../src/client.js';
import type { ChangedKeys, EntitiesChange } from '../../src/entitieschange.js';
import { NoteSchema, TodoSchema } from '../../src/gen/example/todo/v1/todo_pb.js';
import { MemoryKVStore } from '../../src/kv/memory.js';
import type { KVStore } from '../../src/kv/store.js';
import { createTestServer } from '../../src/testing/index.js';

// What SyncClient.onEntitiesChange hands its listeners: per commit, the row
// keys of each listed entity that the commit wrote, or 'unknown'.

const A = 'ws-a';
const B = 'ws-b';
const entities = [ TodoSchema, NoteSchema ] as const;

function offlineClient(kvStore: KVStore) {
	return new SyncClient({
		accountId: 'acct',
		workspaces: [ A, B ],
		defaultWorkspace: A,
		kvStore,
		entities,
		streamEnabled: false,
		pollIntervalMs: 0,
	});
}

const flush = () => new Promise((r) => setTimeout(r, 20));

/** The keys of each entity in each recorded change, as plain values. */
function summarize(changes: EntitiesChange[]) {
	const plain = (keys: ChangedKeys | undefined) =>
		keys === undefined || keys === 'unknown' ? keys : [ ...keys ].sort();
	return changes.map((c) => ({
		workspaceId: c.workspaceId,
		entities: [ ...c.entities ],
		keys: Object.fromEntries(c.entities.map((e) => [ e, plain(c.keys(e)) ])),
	}));
}

describe('onEntitiesChange', () => {
	afterEach(() => {
		vi.unstubAllGlobals();
	});

	it('reports the keys of every row one transaction puts, patches and deletes', async () => {
		const client = offlineClient(new MemoryKVStore());
		await client.mutate.put(TodoSchema, { id: 't3', title: 'to delete' });
		const changes: EntitiesChange[] = [];
		const off = client.onEntitiesChange(A, [ 'todo' ], (c) => changes.push(c));

		await client.transact(async (tx) => {
			await tx.mutate.put(TodoSchema, { id: 't1', title: 'one' });
			await tx.mutate.put(TodoSchema, { id: 't2', title: 'two' });
			await tx.mutate.patch(TodoSchema, 't1', { completed: true });
			await tx.mutate.del(TodoSchema, 't3');
		});

		expect(summarize(changes)).toEqual([
			{ workspaceId: A, entities: [ 'todo' ], keys: { todo: [ 't1', 't2', 't3' ] } },
		]);
		const keys = changes[0]!.keys(TodoSchema);
		expect(keys !== 'unknown' && keys?.has('t2')).toBe(true);
		off();
		await client.close();
	});

	it('reports only the listed entities in the listener workspace', async () => {
		const client = offlineClient(new MemoryKVStore());
		const changes: EntitiesChange[] = [];
		client.onEntitiesChange(A, [ TodoSchema ], (c) => changes.push(c));

		await client.ws(B).mutate.put(TodoSchema, { id: 'other-ws', title: 'B' });
		await client.mutate.put(NoteSchema, { id: 'n1' });
		expect(changes).toEqual([]);

		await client.transact(async (tx) => {
			await tx.mutate.put(TodoSchema, { id: 't1', title: 'one' });
			await tx.mutate.put(NoteSchema, { id: 'n2' });
		});
		expect(summarize(changes)).toEqual([
			{ workspaceId: A, entities: [ 'todo' ], keys: { todo: [ 't1' ] } },
		]);
		// An entity the commit wrote but the listener does not name stays out.
		expect(changes[0]!.keys(NoteSchema)).toBeUndefined();
		expect(changes[0]!.keys('note')).toBeUndefined();
		await client.close();
	});

	it('gives the same change through the workspace client', async () => {
		const client = offlineClient(new MemoryKVStore());
		const changes: EntitiesChange[] = [];
		client.ws(B).onEntitiesChange([ TodoSchema, NoteSchema ], (c) => changes.push(c));

		await client.mutate.put(TodoSchema, { id: 'in-a', title: 'A' });
		await client.ws(B).transact(async (tx) => {
			await tx.mutate.put(NoteSchema, { id: 'n1' });
			await tx.mutate.put(TodoSchema, { id: 't1', title: 'one' });
		});

		// In the order the listener names the entities, not the write order.
		expect(summarize(changes)).toEqual([
			{
				workspaceId: B,
				entities: [ 'todo', 'note' ],
				keys: { todo: [ 't1' ], note: [ 'n1' ] },
			},
		]);
		await client.close();
	});

	it('reports unknown keys for a purge of the workspace', async () => {
		const client = offlineClient(new MemoryKVStore());
		await client.ws(B).mutate.put(TodoSchema, { id: 't1', title: 'one' });
		const changes: EntitiesChange[] = [];
		client.onEntitiesChange(B, [ TodoSchema ], (c) => changes.push(c));

		await client.removeWorkspace(B, { purge: true });

		expect(summarize(changes)).toEqual([
			{ workspaceId: B, entities: [ 'todo' ], keys: { todo: 'unknown' } },
		]);
		await client.close();
	});

	it('reports unknown keys for a bootstrap and the row keys of a later pull', async () => {
		const server = createTestServer({ entities: [ TodoSchema ] });
		server.put(TodoSchema, { id: 't1', title: 'one' });
		const client = new SyncClient({
			entities: [ TodoSchema ],
			transport: server.transport(),
			kvStore: new MemoryKVStore(),
			workspaceId: 'main',
			streamEnabled: false,
			presenceEnabled: false,
			pollIntervalMs: 0,
		});
		const changes: EntitiesChange[] = [];
		client.onEntitiesChange('main', [ TodoSchema ], (c) => changes.push(c));

		await client.start();
		await client.syncNow();
		expect(changes.length).toBeGreaterThan(0);
		expect(changes.every((c) => c.keys(TodoSchema) === 'unknown')).toBe(true);

		changes.length = 0;
		server.put(TodoSchema, { id: 't2', title: 'two' });
		await client.syncNow();
		expect(summarize(changes)).toEqual([
			{ workspaceId: 'main', entities: [ 'todo' ], keys: { todo: [ 't2' ] } },
		]);
		await client.close();
	});

	it('still calls a listener that takes no argument, until it unsubscribes', async () => {
		const client = offlineClient(new MemoryKVStore());
		const cb = vi.fn<() => void>();
		const off = client.onEntitiesChange(A, [ 'todo' ], cb);

		await client.mutate.put(TodoSchema, { id: 't1', title: 'one' });
		expect(cb).toHaveBeenCalledTimes(1);

		off();
		off();
		await client.mutate.put(TodoSchema, { id: 't2', title: 'two' });
		expect(cb).toHaveBeenCalledTimes(1);
		await client.close();
	});

	it('cannot change the touched set through the keys it hands out', async () => {
		const client = offlineClient(new MemoryKVStore());
		let keys: ChangedKeys | undefined;
		client.onEntitiesChange(A, [ 'todo' ], (c) => {
			keys = c.keys('todo');
		});
		await client.mutate.put(TodoSchema, { id: 't1', title: 'one' });

		expect(keys).not.toBe('unknown');
		expect(keys).not.toBeInstanceOf(Set);
		expect((keys as unknown as { add?: unknown }).add).toBeUndefined();
		await client.close();
	});

	it('throws for a schema the client does not register', () => {
		const client = new SyncClient({
			kvStore: new MemoryKVStore(),
			entities: [ TodoSchema ],
			workspaceId: 'main',
			streamEnabled: false,
			pollIntervalMs: 0,
		});
		expect(() => client.onEntitiesChange('main', [ NoteSchema ], () => {})).toThrow(
			/not a registered entity/,
		);
		void client.close();
	});

	it('reports the keys of a commit by another client that shares the store', async () => {
		// The cross-tab channel engages only outside a server runtime.
		vi.stubGlobal('navigator', { userAgent: 'Mozilla/5.0' });
		const kv = new MemoryKVStore();
		const writer = offlineClient(kv);
		const reader = offlineClient(kv);
		const changes: EntitiesChange[] = [];
		reader.onEntitiesChange(A, [ TodoSchema ], (c) => changes.push(c));
		// The writer's first commit opens its own channel; give the reader's
		// listener time to open as well.
		await flush();

		await writer.transact(async (tx) => {
			await tx.mutate.put(TodoSchema, { id: 't1', title: 'one' });
			await tx.mutate.put(TodoSchema, { id: 't2', title: 'two' });
		});
		await flush();

		expect(summarize(changes)).toEqual([
			{ workspaceId: A, entities: [ 'todo' ], keys: { todo: [ 't1', 't2' ] } },
		]);
		await writer.close();
		await reader.close();
	});
});
