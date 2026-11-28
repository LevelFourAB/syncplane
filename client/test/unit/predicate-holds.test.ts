import { type MessageShape, toBinary } from '@bufbuild/protobuf';
import { describe, expect, it, vi } from 'vitest';

import { subscription, SyncClient, type SyncClientOptions } from '../../src/client.js';
import { TodoSchema } from '../../src/gen/example/todo/v1/todo_pb.js';
import {
	IssueSchema,
	PairSchema,
	ProjectSchema,
	UserSchema,
	WidgetSchema,
} from '../../src/gen/syncplane/testdata/v1/testdata_pb.js';
import { FieldHistorySchema } from '../../src/gen/syncplane/v1/history_pb.js';
import { type Subscription, SubscriptionSchema } from '../../src/gen/syncplane/v1/patch_pb.js';
import { MemoryKVStore } from '../../src/kv/memory.js';
import { and, type Cond, type QueryRef } from '../../src/query/index.js';
import { condFromProto } from '../../src/query/proto.js';

// A predicate hold is a runtime-managed predicate subscription layered on the
// declared scope. The held predicates of one entity publish as ONE
// subscription, an `or` of them, so a screen that holds the blocks of many
// pages costs the server one subscription. Everything here is local: the
// scope is readable before any sync runs, and a pull is simulated by
// reporting the generation it served. The wire half is in the integration
// tier.

const entities = [
	TodoSchema,
	WidgetSchema,
	IssueSchema,
	ProjectSchema,
	UserSchema,
	FieldHistorySchema,
] as const;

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

interface Internals {
	ownScopes(): Map<string, Subscription[]>;
	settleScopes(workspaceId: string, gen: number): void;
	scheduleHoldPublish(workspaceId: string): void;
}

const internals = (client: SyncClient<typeof entities>) => client as unknown as Internals;

/** The issue subscriptions the coordinator would be handed for ws1. */
function issueScope(client: SyncClient<typeof entities>): Subscription[] {
	return internals(client).ownScopes().get('ws1')!.filter((s) => s.entity === 'issue');
}

/** Lets the coalesced hold publish run. */
const flush = () => new Promise<void>((r) => queueMicrotask(r));
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const byProject = (id: string) => (i: QueryRef<MessageShape<typeof IssueSchema>>): Cond =>
	i.project.id.eq(id);

describe('predicate holds', () => {
	it('publishes one held predicate as a predicate subscription', async () => {
		const client = newClient();
		expect((await client.query(IssueSchema, {})).coverage.bounds).toEqual([ 'unsubscribed' ]);

		const hold = client.hold(IssueSchema, (i) => i.project.id.eq('p1'));
		const subs = issueScope(client);
		expect(subs).toHaveLength(1);
		expect(subs[0]!.keySet).toBeUndefined();
		expect(condFromProto(subs[0]!.predicate!)).toEqual({
			kind: 'cmp',
			path: [ 'project', 'id' ],
			op: 'eq',
			value: 'p1',
		});
		expect((await client.query(IssueSchema, {})).coverage.bounds).toEqual([ 'predicate' ]);

		hold.release();
		expect(issueScope(client)).toEqual([]);
		await client.close();
	});

	it('merges the held predicates of an entity into one or-subscription', async () => {
		const client = newClient();
		const p1 = client.hold(IssueSchema, (i) => i.project.id.eq('p1'));
		const p2 = client.db.issue.hold((i) => i.project.id.eq('p2'));
		const row = client.hold(IssueSchema, 'i9');
		const subs = issueScope(client);
		expect(subs).toHaveLength(2);
		expect(subs[0]!.keySet?.keys).toEqual([ 'i9' ]);
		const merged = condFromProto(subs[1]!.predicate!);
		expect(merged.kind).toBe('or');
		expect(merged.kind === 'or' && merged.conds.map((c) => c.kind === 'cmp' && c.value).sort())
			.toEqual([ 'p1', 'p2' ]);

		p1.release();
		expect(condFromProto(issueScope(client)[1]!.predicate!)).toMatchObject({
			kind: 'cmp',
			value: 'p2',
		});
		p2.release();
		row.release();
		expect(issueScope(client)).toEqual([]);
		await client.close();
	});

	it('marshals the same set of holds the same way, whatever order they were taken in', async () => {
		const ids = [ 'p3', 'p1', 'p2' ];
		const forward = newClient();
		const backward = newClient();
		for (const id of ids) forward.hold(IssueSchema, byProject(id));
		for (const id of [ ...ids ].reverse()) backward.hold(IssueSchema, byProject(id));
		const bytes = (c: SyncClient<typeof entities>) => toBinary(SubscriptionSchema, issueScope(c)[0]!);
		expect(bytes(forward)).toEqual(bytes(backward));
		await forward.close();
		await backward.close();
	});

	it('shares one entry between holds of an identical predicate', async () => {
		const client = newClient();
		const page = 'p1';
		// Two closures, built apart: identity comes from the compiled condition.
		const first = client.hold(IssueSchema, (i) => i.project.id.eq(page));
		const second = client.hold(IssueSchema, byProject('p1'));
		expect(condFromProto(issueScope(client)[0]!.predicate!).kind).toBe('cmp');

		first.release();
		first.release(); // idempotent
		expect(issueScope(client)).toHaveLength(1);
		second.release();
		expect(issueScope(client)).toEqual([]);
		await client.close();
	});

	it('keeps a released predicate for the grace period, and a re-hold inside it publishes nothing', async () => {
		const client = newClient({ holdGraceMs: 30 });
		client.hold(IssueSchema, byProject('p1')).release();
		await flush();
		const sub = issueScope(client)[0];
		expect(sub).toBeDefined();

		const publish = vi.spyOn(internals(client), 'scheduleHoldPublish');
		const again = client.hold(IssueSchema, byProject('p1'));
		expect(publish).not.toHaveBeenCalled();
		await sleep(60);
		// The same message: the scope did not change.
		expect(issueScope(client)[0]).toBe(sub);

		again.release();
		await sleep(60);
		expect(publish).toHaveBeenCalledTimes(1);
		expect(issueScope(client)).toEqual([]);
		await client.close();
	});

	it('refuses a predicate past maxHeldPredicates, and counts an identical one once', async () => {
		const client = newClient({ maxHeldPredicates: 2 });
		client.hold(IssueSchema, byProject('p1'));
		client.hold(IssueSchema, byProject('p2'));
		expect(() => client.hold(IssueSchema, byProject('p3'))).toThrow(/maxHeldPredicates/);
		client.hold(IssueSchema, byProject('p1'));
		// The cap is per entity.
		client.hold(WidgetSchema, (w) => w.label.eq('x'));
		const merged = condFromProto(issueScope(client)[0]!.predicate!);
		expect(merged.kind === 'or' && merged.conds).toHaveLength(2);
		await client.close();
	});

	it('refuses what a subscription predicate refuses', async () => {
		const client = newClient();
		expect(() => client.hold(IssueSchema, (i) => i.assignee.matches((u) => u.name.eq('Maya'))))
			.toThrow(/matches\(\)/);
		expect(() => client.hold(FieldHistorySchema, (h) => h.sourceEntity.eq('issue'))).toThrow(
			/server-only/,
		);
		expect(() => client.hold(PairSchema, (p) => p.label.eq('x'))).toThrow();
		expect(issueScope(client)).toEqual([]);
		await client.close();
		expect(() => client.hold(IssueSchema, byProject('p1'))).toThrow(/closed/);
	});

	it('adds nothing under full sync or for an entity a declared subscription covers whole', async () => {
		const full = newClient({ subscriptions: [] });
		full.hold(IssueSchema, byProject('p1'));
		expect(internals(full).ownScopes().get('ws1')).toEqual([]);
		await full.close();

		const whole = newClient({ subscriptions: [ subscription(IssueSchema) ] });
		whole.hold(IssueSchema, byProject('p1'));
		expect(issueScope(whole)).toHaveLength(1);
		expect(issueScope(whole)[0]!.predicate).toBeUndefined();
		await whole.close();
	});

	it('reports complete coverage for a query the held predicate contains once ready', async () => {
		const client = newClient();
		const hold = client.hold(IssueSchema, (i) => i.project.id.eq('p1'));
		await flush();
		// A pull served the generation the hold went out with (0: before start).
		internals(client).settleScopes('ws1', 0);
		expect(await hold.ready).toBe('synced');

		const rows = await client.query(IssueSchema, { where: (i) => i.project.id.eq('p1') });
		expect(rows.coverage).toEqual({ complete: true, bounds: [] });
		expect(client.coverageOf(IssueSchema, (i) => i.project.id.eq('p1')).complete).toBe(true);
		expect(client.db.issue.coverageOf((i) => and(i.project.id.eq('p1'), i.state.eq('open'))).complete)
			.toBe(true);
		expect(client.coverageOf(IssueSchema, (i) => i.project.id.eq('p2')).bounds).toEqual([
			'predicate',
		]);
		expect(client.coverageOf(IssueSchema).bounds).toEqual([ 'predicate' ]);

		const other = client.hold(IssueSchema, byProject('p2'));
		expect(client.coverageOf(IssueSchema, (i) => i.project.id.in([ 'p1', 'p2' ])).complete).toBe(
			true,
		);
		other.release();
		hold.release();
		expect(client.coverageOf(IssueSchema, (i) => i.project.id.eq('p1')).bounds).toEqual([
			'unsubscribed',
		]);
		await client.close();
	});

	it('holds per workspace and drops with the workspace', async () => {
		const client = newClient({
			workspaceId: undefined,
			workspaces: [ 'ws1', 'ws2' ],
			accountId: 'acct',
			defaultWorkspace: 'ws1',
		});
		const hold = client.ws('ws2').hold(IssueSchema, byProject('p1'));
		const scopes = internals(client).ownScopes();
		expect(scopes.get('ws1')!.filter((s) => s.entity === 'issue')).toEqual([]);
		expect(scopes.get('ws2')!.filter((s) => s.entity === 'issue')).toHaveLength(1);
		await client.removeWorkspace('ws2');
		expect(await hold.ready).toBe('closed');
		hold.release();
		await client.close();
	});
});
