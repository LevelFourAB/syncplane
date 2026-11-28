// queryServer's read options against the real server: every page, a time
// limit and a signal that cancel the request, failures that tell "not
// reached" from "the server said no", pending writes on top, and query's
// `source: 'auto'` falling back to the local store.

import { createServer, type Server, type Socket } from 'node:net';

import type { MessageShape } from '@bufbuild/protobuf';
import { createConnectTransport } from '@connectrpc/connect-node';
import { afterEach, describe, expect, inject, it } from 'vitest';

import { subscription } from '../../src/client.js';
import { WidgetSchema } from '../../src/gen/syncplane/testdata/v1/testdata_pb.js';
import { ServerQueryError } from '../../src/index.js';
import { MemoryKVStore } from '../../src/kv/memory.js';
import type { Query } from '../../src/query/index.js';
import { freshWorkspace, newClient } from './helpers.js';

/** Keeps writes in the queue until the spec calls syncNow. */
const HOLD = { pushDebounceMs: 60_000, pushMaxDelayMs: 60_000 };

/** A transport to the test server that counts Query calls. */
function countingTransport(): {
	transport: ReturnType<typeof createConnectTransport>;
	queries: () => number;
} {
	let queries = 0;
	const transport = createConnectTransport({
		baseUrl: inject('serverUrl'),
		httpVersion: '1.1',
		interceptors: [ (next) => (req) => {
			if (req.method.name === 'Query') queries++;
			return next(req);
		} ],
	});
	return { transport, queries: () => queries };
}

/** A TCP server that accepts connections and never answers. */
async function silentServer(): Promise<{ url: string; closed: () => number; server: Server }> {
	let closed = 0;
	const sockets = new Set<Socket>();
	const server = createServer((socket) => {
		sockets.add(socket);
		socket.on('close', () => {
			closed++;
			sockets.delete(socket);
		});
		socket.on('error', () => {});
		// Read and drop the request, so that the client's end of the connection
		// reaches this side and closes it.
		socket.resume();
	});
	await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
	const { port } = server.address() as { port: number };
	const close = server.close.bind(server);
	server.close = (cb) => {
		for (const s of sockets) s.destroy();
		return close(cb);
	};
	return { url: `http://127.0.0.1:${port}`, closed: () => closed, server };
}

/** The URL of a port nothing listens on. */
async function refusedUrl(): Promise<string> {
	const server = createServer();
	await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
	const { port } = server.address() as { port: number };
	await new Promise<void>((resolve) => server.close(() => resolve()));
	return `http://127.0.0.1:${port}`;
}

const cleanups: (() => Promise<void> | void)[] = [];
afterEach(async () => {
	for (const fn of cleanups.splice(0)) await fn();
});

async function seedWidgets(ws: string, n: number): Promise<void> {
	const writer = newClient(ws);
	await writer.start();
	for (let i = 0; i < n; i++) {
		await writer.mutate.put(WidgetSchema, { id: `w${String(i).padStart(2, '0')}`, count: i % 7 });
	}
	await writer.syncNow();
	await writer.close();
}

describe('queryServer with `all`', () => {
	it('reads every page, in order, with one request per page', async () => {
		const ws = freshWorkspace();
		await seedWidgets(ws, 23);
		const { transport, queries } = countingTransport();
		const reader = newClient(ws, { transport });
		cleanups.push(() => reader.close());

		const whole = await reader.queryServer(WidgetSchema, { orderBy: (w) => [ w.count.desc() ] });
		expect(whole).toHaveLength(23);

		const before = queries();
		const all = await reader.queryServer(
			WidgetSchema,
			{ orderBy: (w) => [ w.count.desc() ], limit: 5 },
			{ all: true },
		);
		expect(queries() - before).toBe(5);
		expect(all.map((r) => r.key)).toEqual(whole.map((r) => r.key));
		expect(all.hasMore).toBe(false);
		expect(all.coverage.complete).toBe(true);
		expect(all.total).toBe(23);
		expect(all.endCursor).toBeDefined();
	});

	it('pages in key order without orderBy, and starts at `after`', async () => {
		const ws = freshWorkspace();
		await seedWidgets(ws, 11);
		const reader = newClient(ws);
		cleanups.push(() => reader.close());

		const all = await reader.queryServer(WidgetSchema, { limit: 3 }, { all: true });
		const keys = all.map((r) => r.key);
		expect(keys).toEqual([ ...keys ].sort());
		expect(new Set(keys).size).toBe(11);

		const first = await reader.queryServer(WidgetSchema, { limit: 4 });
		const rest = await reader.queryServer(
			WidgetSchema,
			{ limit: 4, after: first.endCursor! },
			{ all: true },
		);
		expect([ ...first, ...rest ].map((r) => r.key)).toEqual(keys);
	});
});

describe('server read failures', () => {
	it('cancels the request when `timeoutMs` passes, and reports it as not reached', async () => {
		const silent = await silentServer();
		cleanups.push(() => new Promise<void>((r) => silent.server.close(() => r())));
		const client = newClient(freshWorkspace(), {
			transport: createConnectTransport({ baseUrl: silent.url, httpVersion: '1.1' }),
		});
		cleanups.push(() => client.close());

		const started = Date.now();
		const err = await client.queryServer(WidgetSchema, {}, { timeoutMs: 100 }).catch((e) => e);
		expect(Date.now() - started).toBeLessThan(3_000);
		expect(err).toBeInstanceOf(ServerQueryError);
		expect(err).toMatchObject({
			reached: false,
			code: 'unavailable',
			transportCode: 'DeadlineExceeded',
		});
		// The connection is dropped, not left waiting.
		await expect.poll(() => silent.closed()).toBeGreaterThan(0);
	});

	it("cancels the request when the signal aborts, and rejects with the signal's reason", async () => {
		const silent = await silentServer();
		cleanups.push(() => new Promise<void>((r) => silent.server.close(() => r())));
		const client = newClient(freshWorkspace(), {
			transport: createConnectTransport({ baseUrl: silent.url, httpVersion: '1.1' }),
		});
		cleanups.push(() => client.close());

		const controller = new AbortController();
		const reason = new Error('navigated away');
		const pending = client.queryServer(WidgetSchema, {}, { signal: controller.signal });
		setTimeout(() => controller.abort(reason), 50);
		await expect(pending).rejects.toBe(reason);
		await expect.poll(() => silent.closed()).toBeGreaterThan(0);
	});

	it('reports a refused connection as not reached, and auto falls back to local rows', async () => {
		const client = newClient(freshWorkspace(), {
			transport: createConnectTransport({ baseUrl: await refusedUrl(), httpVersion: '1.1' }),
			subscriptions: [ subscription(WidgetSchema, (w) => w.count.gte(10)) ],
		});
		cleanups.push(() => client.close());
		await client.mutate.put(WidgetSchema, { id: 'local', count: 1 });

		const err = await client.queryServer(WidgetSchema, {}).catch((e) => e);
		expect(err).toBeInstanceOf(ServerQueryError);
		expect(err).toMatchObject({ reached: false, code: 'unavailable', transportCode: 'Unavailable' });

		const rows = await client.query(WidgetSchema, {}, { source: 'auto' });
		expect(rows.map((r) => r.key)).toEqual([ 'local' ]);
		expect(rows.source).toBe('local');
		expect(rows.coverage.complete).toBe(false);
	});

	it('reports an answer the server refused as reached, with its code', async () => {
		const client = newClient(freshWorkspace(), {
			subscriptions: [ subscription(WidgetSchema, (w) => w.count.gte(10)) ],
		});
		cleanups.push(() => client.close());
		// Past the server's offset limit (Limits.MaxQueryOffset).
		const err = await client.queryServer(WidgetSchema, { offset: 1_000_000 }).catch((e) => e);
		expect(err).toBeInstanceOf(ServerQueryError);
		expect(err).toMatchObject({
			reached: true,
			code: 'invalid_argument',
			transportCode: 'InvalidArgument',
		});
		// auto does not hide it behind the local rows.
		await expect(client.query(WidgetSchema, { offset: 1_000_000 }, { source: 'auto' })).rejects
			.toMatchObject({ reached: true, code: 'invalid_argument' });
	});
});

describe('queryServer with `includePending`', () => {
	it('shows an unpushed edit, delete and create', async () => {
		const ws = freshWorkspace();
		const writer = newClient(ws);
		await writer.start();
		await writer.mutate.put(WidgetSchema, { id: 'a', count: 1, label: 'x' });
		await writer.mutate.put(WidgetSchema, { id: 'b', count: 2, label: 'x' });
		await writer.mutate.put(WidgetSchema, { id: 'c', count: 3, label: 'x' });
		await writer.mutate.put(WidgetSchema, { id: 'e', count: 5, label: 'x' });
		await writer.syncNow();
		await writer.close();

		const reader = newClient(ws, { ...HOLD, kvStore: new MemoryKVStore() });
		cleanups.push(() => reader.close());
		await reader.start();
		await reader.syncNow();
		const confirmed = (await reader.getRow(WidgetSchema, 'b'))!.version;
		await reader.mutate.update(WidgetSchema, 'b', (w) => {
			w.count = 20;
		});
		await reader.mutate.del(WidgetSchema, 'c');
		await reader.mutate.put(WidgetSchema, { id: 'd', count: 4, label: 'x' });
		await reader.mutate.update(WidgetSchema, 'e', (w) => {
			w.label = 'gone';
		});
		expect(await reader.pendingCount()).toBe(4);

		const q: Query<MessageShape<typeof WidgetSchema>> = {
			where: (w) => w.label.eq('x'),
			orderBy: (w) => [ w.count.asc() ],
		};
		const plain = await reader.queryServer(WidgetSchema, q);
		expect(plain.map((r) => [ r.key, r.value.count ])).toEqual([
			[ 'a', 1 ],
			[ 'b', 2 ],
			[ 'c', 3 ],
			[ 'e', 5 ],
		]);

		const merged = await reader.queryServer(WidgetSchema, q, { includePending: true });
		expect(merged.map((r) => [ r.key, r.value.count ])).toEqual([
			[ 'a', 1 ],
			[ 'd', 4 ],
			[ 'b', 20 ],
		]);
		expect(merged.find((r) => r.key === 'b')?.version).toBe(confirmed);
		expect(merged.find((r) => r.key === 'd')?.version).toBe(0n);
		// What a local read of the same query shows.
		expect(merged.map((r) => r.key)).toEqual((await reader.query(WidgetSchema, q)).map((r) => r.key));

		// Once pushed, the server agrees.
		await reader.syncNow();
		expect((await reader.queryServer(WidgetSchema, q)).map((r) => r.key)).toEqual(
			merged.map((r) => r.key),
		);
	});

	it('applies an unpushed patch to a row the client does not hold', async () => {
		const ws = freshWorkspace();
		await seedWidgets(ws, 3);
		const reader = newClient(ws, {
			...HOLD,
			subscriptions: [ subscription(WidgetSchema, (w) => w.count.gte(100)) ],
		});
		cleanups.push(() => reader.close());
		await reader.start();
		await reader.syncNow();
		expect(await reader.scan(WidgetSchema)).toHaveLength(0);

		await reader.mutate.patch(WidgetSchema, 'w01', { label: 'edited' });
		const merged = await reader.queryServer(WidgetSchema, {}, { includePending: true });
		expect(merged.map((r) => [ r.key, r.value.label ])).toEqual([
			[ 'w00', '' ],
			[ 'w01', 'edited' ],
			[ 'w02', '' ],
		]);

		const viaQuery = await reader.query(WidgetSchema, {}, { source: 'server' });
		expect(viaQuery.find((r) => r.key === 'w01')?.value.label).toBe('edited');
		expect(viaQuery.source).toBe('server');
	});
});
