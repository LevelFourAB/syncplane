import { create, type MessageShape, toBinary } from '@bufbuild/protobuf';
import { Code, ConnectError, createRouterTransport, type Transport } from '@connectrpc/connect';
import { describe, expect, it } from 'vitest';

import { subscription, SyncClient, type SyncClientOptions } from '../../src/client.js';
import { CodeInternal, CodeWorkspaceAccessRevoked, ErrorCodeMetadataKey } from '../../src/codes.js';
import { WidgetSchema } from '../../src/gen/syncplane/testdata/v1/testdata_pb.js';
import { type QueryRequest, SyncService } from '../../src/gen/syncplane/v1/service_pb.js';
import { ServerQueryError } from '../../src/index.js';
import { MemoryKVStore } from '../../src/kv/memory.js';
import type { Cond, OrderKey, PageWindow } from '../../src/query/ast.js';
import type { Query } from '../../src/query/index.js';
import { mergePending } from '../../src/query/pending.js';
import { type Row, rowOf } from '../../src/read.js';
import { serverQueryFailure } from '../../src/serverquery.js';

type Widget = MessageShape<typeof WidgetSchema>;

const where = { workspaceId: 'ws1', entity: 'widget' };

describe('serverQueryFailure', () => {
	const classify = (err: unknown, signal?: AbortSignal) => serverQueryFailure(err, signal, where);

	it.each([
		[ 'Unavailable', Code.Unavailable ],
		[ 'DeadlineExceeded', Code.DeadlineExceeded ],
		[ 'Canceled', Code.Canceled ],
	])('reports %s as not reached', (name, code) => {
		const err = classify(new ConnectError('down', code));
		expect(err).toBeInstanceOf(ServerQueryError);
		expect(err).toMatchObject({
			reached: false,
			code: 'unavailable',
			transportCode: name,
			workspaceId: 'ws1',
			entity: 'widget',
		});
	});

	it('reports a failed fetch as not reached', () => {
		// What connect-web makes of a fetch that got no response.
		const fetchFailed = ConnectError.from(new TypeError('Failed to fetch'));
		expect(fetchFailed.code).toBe(Code.Unknown);
		expect(classify(fetchFailed)).toMatchObject({ reached: false, code: 'unavailable' });
		// And a TypeError a custom transport lets through unwrapped.
		const raw = classify(new TypeError('fetch failed'));
		expect(raw).toMatchObject({ reached: false, code: 'unavailable' });
		expect((raw as ServerQueryError).transportCode).toBeUndefined();
	});

	it('reports Unknown with response headers as an answer', () => {
		const err = classify(
			new ConnectError('boom', Code.Unknown, { 'content-type': 'application/json' }),
		);
		expect(err).toMatchObject({ reached: true, code: CodeInternal, transportCode: 'Unknown' });
	});

	it("carries the server's tagged code, else one named from the Connect code", () => {
		const tagged = new ConnectError('gone', Code.PermissionDenied);
		tagged.metadata.set(ErrorCodeMetadataKey, CodeWorkspaceAccessRevoked);
		expect(classify(tagged)).toMatchObject({
			reached: true,
			code: CodeWorkspaceAccessRevoked,
			transportCode: 'PermissionDenied',
		});
		expect(classify(new ConnectError('no', Code.PermissionDenied))).toMatchObject({
			reached: true,
			code: 'permission_denied',
		});
		expect(classify(new ConnectError('bad', Code.InvalidArgument))).toMatchObject({
			reached: true,
			code: 'invalid_argument',
		});
		expect(classify(new ConnectError('nope', Code.NotFound))).toMatchObject({
			reached: true,
			code: CodeInternal,
			transportCode: 'NotFound',
		});
	});

	it("rejects with the signal's reason once the caller aborted", () => {
		const controller = new AbortController();
		const reason = new Error('user left');
		controller.abort(reason);
		expect(classify(new ConnectError('canceled', Code.Canceled), controller.signal)).toBe(reason);
	});

	it('passes any other error through unchanged', () => {
		const err = new RangeError('bad cursor');
		expect(classify(err)).toBe(err);
	});
});

describe('mergePending', () => {
	const row = (key: string, count: number, version = 5n): Row<Widget> =>
		rowOf(WidgetSchema, key, create(WidgetSchema, { id: key, count }), 'ws1', version, undefined);
	const byCount: OrderKey[] = [ { path: [ 'count' ], dir: 'asc' } ];
	const atLeast = (n: number): Cond => ({ kind: 'cmp', path: [ 'count' ], op: 'gte', value: n });
	const keys = (rows: Row<Widget>[]) => rows.map((r) => r.key);

	it('replaces, removes and adds rows by key, then sorts', () => {
		const server = [ row('a', 1), row('b', 2), row('c', 3) ];
		const out = mergePending(
			{ rows: server, hasMore: false },
			{
				local: new Map([
					[ 'b', row('b', 9, 4n) ],
					[ 'c', undefined ],
					[ 'd', row('d', 0, 0n) ],
				]),
			},
			{ orderBy: byCount },
			WidgetSchema,
		);
		expect(keys(out)).toEqual([ 'd', 'a', 'b' ]);
		expect(out.find((r) => r.key === 'b')).toMatchObject({ version: 4n, value: { count: 9 } });
		// An untouched row is the server's own object.
		expect(out.find((r) => r.key === 'a')).toBe(server[0]);
	});

	it('tests a touched row against the predicate again', () => {
		const out = mergePending(
			{ rows: [ row('a', 5), row('b', 6) ], hasMore: false },
			{ local: new Map([ [ 'a', row('a', 1) ], [ 'c', row('c', 1) ], [ 'd', row('d', 7) ] ]) },
			{ where: atLeast(5) },
			WidgetSchema,
		);
		expect(keys(out)).toEqual([ 'b', 'd' ]);
	});

	it('adds nothing past the last row of a page with more', () => {
		const out = mergePending(
			{ rows: [ row('a', 1), row('b', 3) ], hasMore: true },
			{ local: new Map([ [ 'x', row('x', 2) ], [ 'y', row('y', 4) ], [ 'a', row('a', 8) ] ]) },
			{ orderBy: byCount },
			WidgetSchema,
		);
		// x sorts inside the page; y and the moved a belong to a later one.
		expect(keys(out)).toEqual([ 'x', 'b' ]);
	});

	it('adds nothing before the first row of an offset page, and nothing to an empty one', () => {
		const pending = { local: new Map([ [ 'x', row('x', 0) ], [ 'y', row('y', 5) ] ]) };
		const out = mergePending(
			{ rows: [ row('a', 2), row('b', 3) ], hasMore: false },
			pending,
			{ orderBy: byCount, offset: 2 },
			WidgetSchema,
		);
		expect(keys(out)).toEqual([ 'a', 'b', 'y' ]);
		expect(
			mergePending({ rows: [], hasMore: false }, pending, { offset: 10 }, WidgetSchema),
		).toEqual([]);
	});

	it("keeps a local row inside the query's cursor window", () => {
		const window: PageWindow = {
			backward: false,
			seek: {},
			within: (_value, key) => key > 'b',
		};
		const out = mergePending(
			{ rows: [ row('c', 1) ], hasMore: false, window },
			{ local: new Map([ [ 'a', row('a', 1) ], [ 'd', row('d', 1) ] ]) },
			{},
			WidgetSchema,
		);
		expect(keys(out)).toEqual([ 'c', 'd' ]);
	});

	it('rewrites a row it has no local view of', () => {
		const out = mergePending(
			{ rows: [ row('a', 1), row('b', 2) ], hasMore: false },
			{
				local: new Map(),
				rewrite: (r) => r.key === 'a' ? { ...r, value: { ...r.value, count: 10 } } : undefined,
			},
			{ orderBy: byCount, where: atLeast(1) },
			WidgetSchema,
		);
		expect(keys(out)).toEqual([ 'b', 'a' ]);
		expect(out[1]).toMatchObject({ version: 5n, value: { count: 10 } });
	});

	it('treats a condition across a reference as unknown', () => {
		const rel: Cond = { kind: 'rel', path: [ 'owner' ], cond: atLeast(0) };
		const q = { where: { kind: 'and' as const, conds: [ rel, atLeast(5) ] } };
		const out = mergePending(
			{ rows: [ row('a', 5), row('b', 6) ], hasMore: false },
			// a still passes what can be tested; b fails it; c is unknown, so not added.
			{ local: new Map([ [ 'a', row('a', 7) ], [ 'b', row('b', 1) ], [ 'c', row('c', 9) ] ]) },
			q,
			WidgetSchema,
		);
		expect(keys(out)).toEqual([ 'a' ]);
		// Under `or`, a row-local match settles it, so a local row is added.
		const either = mergePending(
			{ rows: [], hasMore: false },
			{ local: new Map([ [ 'c', row('c', 9) ] ]) },
			{ where: { kind: 'or', conds: [ rel, atLeast(5) ] } },
			WidgetSchema,
		);
		expect(keys(either)).toEqual([ 'c' ]);
	});
});

// ---------------------------------------------------------------------------
// The client surface, against an in-memory server.

interface FakeServer {
	transport: Transport;
	requests: QueryRequest[];
}

/**
 * A Query handler over `rows`, in key order, honouring `limit` and an
 * `after` cursor that is the previous page's last key. Every other RPC is
 * unreachable, so a started client goes offline.
 */
function fakeServer(
	rows: Widget[],
	opts: { fail?: () => Error; delayMs?: number } = {},
): FakeServer {
	const requests: QueryRequest[] = [];
	const down = () => new ConnectError('server unreachable', Code.Unavailable);
	const transport = createRouterTransport(({ service }) => {
		service(SyncService, {
			async query(req, ctx) {
				requests.push(req);
				if (opts.delayMs !== undefined) {
					await new Promise<void>((resolve, reject) => {
						const timer = setTimeout(resolve, opts.delayMs);
						ctx.signal.addEventListener('abort', () => {
							clearTimeout(timer);
							reject(ctx.signal.reason);
						});
					});
				}
				if (opts.fail) throw opts.fail();
				const after = new TextDecoder().decode(req.after);
				const sorted = [ ...rows ].sort((a, b) => a.id < b.id ? -1 : 1).filter((r) => r.id > after);
				const limit = req.limit > 0 ? req.limit : 1000;
				const page = sorted.slice(0, limit);
				const last = page[page.length - 1];
				return {
					rows: page.map((r) => ({
						entity: 'widget',
						key: r.id,
						version: 3n,
						body: { case: 'value' as const, value: toBinary(WidgetSchema, r) },
					})),
					hasMore: sorted.length > limit,
					endCursor: last ? new TextEncoder().encode(last.id) : new Uint8Array(0),
				};
			},
			// eslint-disable-next-line require-yield
			async *bootstrap() {
				throw down();
			},
			pull() {
				throw down();
			},
			push() {
				throw down();
			},
		});
	});
	return { transport, requests };
}

const entities = [ WidgetSchema ] as const;

function newClient(
	transport: Transport,
	overrides: Partial<SyncClientOptions<typeof entities>> = {},
): SyncClient<typeof entities> {
	return new SyncClient({
		workspaceId: 'ws1',
		kvStore: new MemoryKVStore(),
		entities,
		streamEnabled: false,
		pollIntervalMs: 0,
		transport,
		...overrides,
	});
}

const widget = (id: string, count = 0) => create(WidgetSchema, { id, count });

describe('queryServer options', () => {
	it('refuses `all` with offset or before', async () => {
		const client = newClient(fakeServer([]).transport);
		await expect(client.queryServer(WidgetSchema, { offset: 1 }, { all: true })).rejects.toThrow(
			/offset/,
		);
		const cursor = (await client.queryServer(WidgetSchema, {})).endCursor;
		expect(cursor).toBeUndefined();
		await expect(
			client.queryServer(WidgetSchema, { before: 'AQ' as never }, { all: true }),
		).rejects.toThrow(/before/);
		await client.close();
	});

	it('reads every page with `all`, and marks the result whole', async () => {
		const server = fakeServer([ 'a', 'b', 'c', 'd', 'e' ].map((id) => widget(id)));
		const client = newClient(server.transport);
		const one = await client.queryServer(WidgetSchema, { limit: 2 });
		expect(one.map((r) => r.key)).toEqual([ 'a', 'b' ]);
		expect(one.hasMore).toBe(true);
		expect(one.coverage.complete).toBe(false);
		expect(one.source).toBe('server');

		server.requests.length = 0;
		const all = await client.queryServer(WidgetSchema, { limit: 2 }, { all: true });
		expect(all.map((r) => r.key)).toEqual([ 'a', 'b', 'c', 'd', 'e' ]);
		expect(all.hasMore).toBe(false);
		expect(all.coverage.complete).toBe(true);
		expect(all.total).toBe(5);
		expect(server.requests.map((r) => new TextDecoder().decode(r.after))).toEqual([ '', 'b', 'd' ]);
		expect(server.requests.every((r) => r.limit === 2)).toBe(true);
		await client.close();
	});

	it('rejects as not reached when the time limit passes', async () => {
		const server = fakeServer([ widget('a') ], { delayMs: 5_000 });
		const client = newClient(server.transport);
		const started = Date.now();
		const err = await client.queryServer(WidgetSchema, {}, { timeoutMs: 30 }).catch((e) => e);
		expect(Date.now() - started).toBeLessThan(2_000);
		expect(err).toBeInstanceOf(ServerQueryError);
		expect(err).toMatchObject({ reached: false, transportCode: 'DeadlineExceeded' });
		await client.close();
	});

	it("rejects with the signal's reason when it aborts", async () => {
		const server = fakeServer([ widget('a') ], { delayMs: 5_000 });
		const client = newClient(server.transport);
		const controller = new AbortController();
		const pending = client.queryServer(WidgetSchema, {}, { signal: controller.signal });
		setTimeout(() => controller.abort(), 10);
		const err = await pending.catch((e) => e);
		expect(err).toBeInstanceOf(DOMException);
		expect((err as DOMException).name).toBe('AbortError');
		// Already aborted: nothing is sent.
		server.requests.length = 0;
		await expect(client.queryServer(WidgetSchema, {}, { signal: controller.signal })).rejects
			.toBe(controller.signal.reason);
		expect(server.requests).toHaveLength(0);
		await client.close();
	});

	it("puts this client's pending writes on top with `includePending`", async () => {
		const server = fakeServer([ widget('a', 1), widget('b', 2), widget('c', 3) ]);
		const client = newClient(server.transport);
		// Never started, so every write stays in the queue.
		await client.mutate.put(WidgetSchema, { id: 'b', count: 20 });
		await client.mutate.del(WidgetSchema, 'c');
		await client.mutate.put(WidgetSchema, { id: 'd', count: 4 });
		await client.mutate.put(WidgetSchema, { id: 'e', count: 0 });
		const q: Query<Widget> = { where: (w) => w.count.gte(1), orderBy: (w) => [ w.count.asc() ] };

		const plain = await client.queryServer(WidgetSchema, q);
		expect(plain.map((r) => r.key)).toEqual([ 'a', 'b', 'c' ]);

		const merged = await client.queryServer(WidgetSchema, q, { includePending: true });
		expect(merged.map((r) => [ r.key, r.value.count, r.version ])).toEqual([
			[ 'a', 1, 3n ],
			[ 'd', 4, 0n ],
			[ 'b', 20, 0n ],
		]);
		expect(merged.total).toBe(3);
		await client.close();
	});

	it('applies a queued patch to a row the client does not hold', async () => {
		const server = fakeServer([ widget('a', 1), widget('b', 2) ]);
		const client = newClient(server.transport);
		await client.mutate.patch(WidgetSchema, 'a', { label: 'edited' });
		const merged = await client.queryServer(WidgetSchema, {}, { includePending: true });
		expect(merged.map((r) => [ r.key, r.value.label, r.value.count, r.version ])).toEqual([
			[ 'a', 'edited', 1, 3n ],
			[ 'b', '', 2, 3n ],
		]);
		await client.close();
	});
});

describe("query source 'auto'", () => {
	it('reads locally, without a request, when the local store covers the query', async () => {
		const server = fakeServer([ widget('a') ]);
		// No subscriptions: full sync, so everything is covered.
		const client = newClient(server.transport);
		await client.mutate.put(WidgetSchema, { id: 'z', count: 1 });
		const rows = await client.query(WidgetSchema, {}, { source: 'auto' });
		expect(rows.map((r) => r.key)).toEqual([ 'z' ]);
		expect(rows.source).toBe('local');
		expect(server.requests).toHaveLength(0);
		await client.close();
	});

	it('reads the server, with pending writes, when the local store does not cover it', async () => {
		const server = fakeServer([ widget('a', 1), widget('b', 1) ]);
		const client = newClient(server.transport, {
			subscriptions: [ subscription(WidgetSchema, (w) => w.count.gte(10)) ],
		});
		await client.mutate.put(WidgetSchema, { id: 'z', count: 1 });
		const local = await client.query(WidgetSchema, { where: (w) => w.count.lt(10) });
		expect(local.coverage.complete).toBe(false);

		const rows = await client.query(
			WidgetSchema,
			{ where: (w) => w.count.lt(10) },
			{ source: 'auto' },
		);
		expect(rows.map((r) => r.key)).toEqual([ 'a', 'b', 'z' ]);
		expect(rows.source).toBe('server');
		expect(server.requests).toHaveLength(1);
		// Covered by the subscription: local.
		const covered = await client.query(
			WidgetSchema,
			{ where: (w) => w.count.gte(20) },
			{ source: 'auto' },
		);
		expect(covered.source).toBe('local');
		expect(server.requests).toHaveLength(1);
		await client.close();
	});

	it('falls back to the local result when the server is not reached', async () => {
		const server = fakeServer([ widget('a') ], {
			fail: () => new ConnectError('down', Code.Unavailable),
		});
		const client = newClient(server.transport, {
			subscriptions: [ subscription(WidgetSchema, (w) => w.count.gte(10)) ],
		});
		await client.mutate.put(WidgetSchema, { id: 'z', count: 1 });
		const rows = await client.query(WidgetSchema, {}, { source: 'auto' });
		expect(rows.map((r) => r.key)).toEqual([ 'z' ]);
		expect(rows.source).toBe('local');
		expect(rows.coverage.complete).toBe(false);
		expect(server.requests).toHaveLength(1);
		// 'server' does not fall back.
		await expect(client.query(WidgetSchema, {}, { source: 'server' })).rejects.toMatchObject({
			reached: false,
		});
		await client.close();
	});

	it('rejects when the server answers with an error', async () => {
		const server = fakeServer([], {
			fail: () => new ConnectError('denied', Code.PermissionDenied),
		});
		const client = newClient(server.transport, {
			subscriptions: [ subscription(WidgetSchema, (w) => w.count.gte(10)) ],
		});
		await expect(client.query(WidgetSchema, {}, { source: 'auto' })).rejects.toMatchObject({
			name: 'ServerQueryError',
			reached: true,
			code: 'permission_denied',
		});
		await client.close();
	});

	it('reads locally without a request while the client is offline', async () => {
		const server = fakeServer([ widget('a') ]);
		const client = newClient(server.transport, {
			subscriptions: [ subscription(WidgetSchema, (w) => w.count.gte(10)) ],
		});
		await client.start();
		for (let i = 0; i < 200 && client.status().lastError === undefined; i++) {
			await new Promise((r) => setTimeout(r, 5));
		}
		expect(client.status()).toMatchObject({ online: false });
		const rows = await client.query(WidgetSchema, {}, { source: 'auto' });
		expect(rows.source).toBe('local');
		expect(server.requests).toHaveLength(0);
		await client.close();
	});

	it('reaches the server through the db facade and a workspace scope', async () => {
		const server = fakeServer([ widget('a') ]);
		const client = newClient(server.transport);
		expect((await client.db.widget.query({}, { source: 'server' })).source).toBe('server');
		expect((await client.ws('ws1').query(WidgetSchema, {}, { source: 'server' })).source).toBe(
			'server',
		);
		expect((await client.db.widget.queryServer({}, { all: true })).map((r) => r.key)).toEqual([
			'a',
		]);
		await expect(client.query(WidgetSchema, {}, { source: 'remote' as never })).rejects.toThrow(
			/unknown source/,
		);
		await client.close();
	});
});
