import { Code, ConnectError, createRouterTransport, type Transport } from '@connectrpc/connect';
import { afterEach, describe, expect, it, vi } from 'vitest';

import {
	type HoldHandle,
	subscription,
	SyncClient,
	type SyncClientOptions,
} from '../../src/client.js';
import { TodoSchema } from '../../src/gen/example/todo/v1/todo_pb.js';
import {
	IssueSchema,
	ProjectSchema,
	UserSchema,
	WidgetSchema,
} from '../../src/gen/syncplane/testdata/v1/testdata_pb.js';
import type { Subscription } from '../../src/gen/syncplane/v1/patch_pb.js';
import { SyncService } from '../../src/gen/syncplane/v1/service_pb.js';
import { MemoryKVStore } from '../../src/kv/memory.js';
import { condFromProto } from '../../src/query/proto.js';

// What a hold's `ready` resolves with, and when. It never rejects: it resolves
// 'synced' once a pull served the hold's scope, and earlier with the reason it
// stopped waiting. Pulls are simulated by reporting the generation they
// served; "offline" is produced by a transport that refuses every call, which
// is how a client that cannot reach its server looks to the coordinator.

const entities = [ TodoSchema, WidgetSchema, IssueSchema, ProjectSchema, UserSchema ] as const;

function newClient(
	overrides: Partial<SyncClientOptions<typeof entities>> = {},
): SyncClient<typeof entities> {
	return new SyncClient({
		workspaceId: 'ws1',
		kvStore: new MemoryKVStore(),
		entities,
		streamEnabled: false,
		pollIntervalMs: 0,
		subscriptions: [ subscription(TodoSchema) ],
		holdGraceMs: 0,
		...overrides,
	});
}

/** A transport whose server is unreachable; records the scope of each request. */
function unreachable(): { transport: Transport; scopes: Subscription[][] } {
	const scopes: Subscription[][] = [];
	const down = () => new ConnectError('server unreachable', Code.Unavailable);
	const transport = createRouterTransport(({ service }) => {
		service(SyncService, {
			// eslint-disable-next-line require-yield
			async *bootstrap(req) {
				scopes.push(req.subscriptions);
				throw down();
			},
			pull(req) {
				scopes.push(req.subscriptions);
				throw down();
			},
			push() {
				throw down();
			},
		});
	});
	return { transport, scopes };
}

const settle = (client: SyncClient<typeof entities>, gen: number) =>
	(client as unknown as { settleScopes(ws: string, gen: number): void }).settleScopes('ws1', gen);
const flush = () => new Promise<void>((r) => queueMicrotask(r));

/** What `ready` resolved with within `ms`, or 'pending'. */
function within(hold: HoldHandle, ms: number): Promise<string> {
	return Promise.race([
		hold.ready,
		new Promise<string>((r) => setTimeout(() => r('pending'), ms)),
	]);
}

async function waitFor(cond: () => boolean): Promise<void> {
	for (let i = 0; i < 200 && !cond(); i++) await new Promise((r) => setTimeout(r, 5));
	expect(cond()).toBe(true);
}

afterEach(() => {
	vi.useRealTimers();
});

describe('hold ready', () => {
	it("resolves 'synced' once a pull served the generation the hold went out with", async () => {
		const client = newClient();
		const row = client.hold(WidgetSchema, 'a');
		const pred = client.hold(WidgetSchema, (w) => w.label.eq('x'));
		await flush();
		expect(await within(row, 5)).toBe('pending');
		settle(client, 0);
		expect(await row.ready).toBe('synced');
		expect(await pred.ready).toBe('synced');
		await client.close();
	});

	it("resolves at once with 'synced' for a re-hold of an entry a pull already served", async () => {
		const client = newClient({ holdGraceMs: 1000 });
		const first = client.hold(WidgetSchema, 'a');
		const pred = client.hold(WidgetSchema, (w) => w.label.eq('x'));
		await flush();
		settle(client, 0);
		await first.ready;

		const second = client.hold(WidgetSchema, 'a');
		expect(await within(second, 5)).toBe('synced');
		pred.release();
		// Re-held inside the grace: the predicate never left the scope.
		const again = client.hold(WidgetSchema, (w) => w.label.eq('x'));
		expect(await within(again, 5)).toBe('synced');
		await client.close();
	});

	it("waits for the next publish when the re-held entry's publish is pending", async () => {
		const client = newClient();
		const first = client.hold(WidgetSchema, 'a');
		const second = client.hold(WidgetSchema, 'a');
		await flush();
		settle(client, 0);
		expect(await first.ready).toBe('synced');
		expect(await second.ready).toBe('synced');
		await client.close();
	});

	it("resolves 'released', 'closed', and 'closed' for a removed workspace", async () => {
		const client = newClient({
			workspaceId: undefined,
			workspaces: [ 'ws1', 'ws2' ],
			accountId: 'acct',
		});
		const released = client.ws('ws1').hold(WidgetSchema, (w) => w.label.eq('x'));
		released.release();
		expect(await released.ready).toBe('released');

		const removed = client.ws('ws2').hold(WidgetSchema, 'a');
		await client.removeWorkspace('ws2');
		expect(await removed.ready).toBe('closed');

		const closed = client.ws('ws1').hold(WidgetSchema, 'a');
		await client.close();
		expect(await closed.ready).toBe('closed');
	});

	for (const form of [ 'row', 'predicate' ] as const) {
		const take = (client: SyncClient<typeof entities>, timeoutMs?: number) =>
			form === 'row'
				? client.hold(WidgetSchema, 'a', { timeoutMs })
				: client.hold(WidgetSchema, (w) => w.label.eq('x'), { timeoutMs });

		it(`resolves 'timeout' for a ${form} hold and keeps it in scope`, async () => {
			const client = newClient();
			const hold = take(client, 10);
			expect(await hold.ready).toBe('timeout');
			expect((await client.query(WidgetSchema, {})).coverage.bounds).toEqual([ 'predicate' ]);
			hold.release();
			await client.close();
		});

		it(`clears the timeout timer of a ${form} hold on release and on close`, async () => {
			vi.useFakeTimers({ toFake: [ 'setTimeout', 'clearTimeout' ] });
			const client = newClient();
			const released = take(client, 60_000);
			expect(vi.getTimerCount()).toBe(1);
			released.release();
			expect(vi.getTimerCount()).toBe(0);
			expect(await released.ready).toBe('released');

			const closed = take(client, 60_000);
			expect(vi.getTimerCount()).toBe(1);
			await client.close();
			expect(vi.getTimerCount()).toBe(0);
			expect(await closed.ready).toBe('closed');
		});

		it(`clears the timeout timer of a ${form} hold once it syncs`, async () => {
			vi.useFakeTimers({ toFake: [ 'setTimeout', 'clearTimeout' ] });
			const client = newClient();
			const hold = take(client, 60_000);
			await flush();
			settle(client, 0);
			expect(await hold.ready).toBe('synced');
			expect(vi.getTimerCount()).toBe(0);
			await client.close();
		});

		it(`does not treat a ${form} hold before start() as offline`, async () => {
			const client = newClient();
			expect(client.status().online).toBe(false);
			expect(await take(client, 20).ready).toBe('timeout');
			await client.close();
		});

		it(`resolves 'offline' for a ${form} hold when the first cycle cannot reach the server`, async () => {
			const { transport } = unreachable();
			const client = newClient({ transport });
			const waiting = take(client);
			await client.start();
			expect(await waiting.ready).toBe('offline');

			// Offline now: a new hold does not wait.
			const later = form === 'row'
				? client.hold(WidgetSchema, 'b')
				: client.hold(WidgetSchema, (w) => w.label.eq('y'));
			expect(await within(later, 0)).toBe('offline');
			await client.close();
		});
	}

	it('refuses a negative or NaN timeout and waits without a limit past the timer range', async () => {
		vi.useFakeTimers({ toFake: [ 'setTimeout', 'clearTimeout' ] });
		const client = newClient();
		expect(() => client.hold(WidgetSchema, 'a', { timeoutMs: -1 })).toThrow(RangeError);
		expect(() => client.hold(WidgetSchema, 'a', { timeoutMs: Number.NaN })).toThrow(RangeError);
		client.hold(WidgetSchema, 'a', { timeoutMs: Number.POSITIVE_INFINITY });
		expect(vi.getTimerCount()).toBe(0);
		await client.close();
	});

	it('sends holds taken before start() with the first cycle', async () => {
		const { transport, scopes } = unreachable();
		const client = newClient({ transport });
		client.hold(WidgetSchema, 'a');
		client.hold(IssueSchema, (i) => i.project.id.eq('p1'));
		await client.start();
		await waitFor(() => scopes.length > 0);

		const first = scopes[0]!;
		expect(first.map((s) => s.entity)).toEqual([ 'todo', 'widget', 'issue' ]);
		expect(first[1]!.keySet?.keys).toEqual([ 'a' ]);
		expect(condFromProto(first[2]!.predicate!)).toMatchObject({ kind: 'cmp', value: 'p1' });
		await client.close();
	});
});
