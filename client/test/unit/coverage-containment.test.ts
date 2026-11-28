import { create, type DescMessage, type MessageShape } from '@bufbuild/protobuf';
import { describe, expect, it } from 'vitest';

import { subscription, SyncClient } from '../../src/client.js';
import { TodoSchema } from '../../src/gen/example/todo/v1/todo_pb.js';
import {
	IssueSchema,
	PairSchema,
	ProjectSchema,
	UserSchema,
	WidgetSchema,
} from '../../src/gen/syncplane/testdata/v1/testdata_pb.js';
import {
	KeySetSchema,
	type Subscription,
	SubscriptionSchema,
	WindowSchema,
} from '../../src/gen/syncplane/v1/patch_pb.js';
import { CmpOp, ConditionSchema } from '../../src/gen/syncplane/v1/query_pb.js';
import { MemoryKVStore } from '../../src/kv/memory.js';
import { entityDefOf } from '../../src/mutations.js';
import type { Cond, Scalar } from '../../src/query/ast.js';
import { queryContainmentOf, subscriptionsCover } from '../../src/query/containment.js';
import { and, compileQuery, not, or, type QueryRef } from '../../src/query/index.js';
import { condToProto } from '../../src/query/proto.js';
import { prepareQuery, toWirePaths } from '../../src/query/wire.js';

// The containment rule decides whether a query asks only for rows the
// subscriptions sync. A false "yes" reports rows as absent that never synced,
// so the negative cases matter as much as the positive ones: every rule the
// check does not understand must answer "no".

type Where<D extends DescMessage> = (w: QueryRef<MessageShape<D>>) => Cond;

/** A subscription compiled the way the client compiles one. */
function pred<D extends DescMessage>(schema: D, where: Where<D>): Subscription {
	const wire = toWirePaths(schema, prepareQuery(schema, compileQuery({ where })));
	return create(SubscriptionSchema, {
		entity: entityDefOf(schema).name,
		predicate: condToProto(wire.where!),
	});
}

/** A subscription from a raw wire-path condition, for shapes the DSL refuses. */
const rawPred = (entity: string, cond: Cond): Subscription =>
	create(SubscriptionSchema, { entity, predicate: condToProto(cond) });

const keys = (entity: string, ...k: string[]): Subscription =>
	create(SubscriptionSchema, { entity, keySet: create(KeySetSchema, { keys: k }) });

function windowed<D extends DescMessage>(schema: D, where: Where<D>): Subscription {
	const sub = pred(schema, where);
	sub.window = create(WindowSchema, { limit: 10, byRecency: true });
	return sub;
}

/** Whether a query, compiled the way a local read compiles one, is contained. */
function covers<D extends DescMessage>(schema: D, subs: Subscription[], where: Where<D>): boolean {
	const prepared = prepareQuery(schema, compileQuery({ where }));
	const query = queryContainmentOf(schema, entityDefOf(schema).keyFields, prepared.where)!;
	return subscriptionsCover(query.whereIn('ws1')!, subs, query.keyFields);
}

/** The same check for a raw wire-path query condition. */
const coversRaw = (schema: DescMessage, subs: Subscription[], where: Cond): boolean =>
	subscriptionsCover(where, subs, entityDefOf(schema).keyFields);

type W = Where<typeof WidgetSchema>;

interface Case {
	name: string;
	subs: Subscription[];
	/** A query predicate, or a raw wire-path one for shapes the DSL types refuse. */
	where: W | Cond;
	want: boolean;
}

const cmp = (path: string, op: 'eq' | 'gt' | 'gte' | 'lt' | 'lte', value: Scalar): Cond => ({
	kind: 'cmp',
	path: [ path ],
	op,
	value,
});

const w = (where: W) => pred(WidgetSchema, where);

const widgetCases: Case[] = [
	// Equality and membership.
	{
		name: 'eq implies the same eq',
		subs: [ w((r) => r.count.eq(3)) ],
		where: (r) => r.count.eq(3),
		want: true,
	},
	{
		name: 'a narrower conjunction is contained',
		subs: [ w((r) => r.count.eq(3)) ],
		where: (r) => and(r.count.eq(3), r.label.eq('x')),
		want: true,
	},
	{
		name: 'eq implies an in holding it',
		subs: [ w((r) => r.count.in([ 1, 2, 3 ])) ],
		where: (r) => r.count.eq(2),
		want: true,
	},
	{
		name: 'in implies a superset in',
		subs: [ w((r) => r.count.in([ 1, 2, 3 ])) ],
		where: (r) => r.count.in([ 1, 3 ]),
		want: true,
	},
	{
		name: 'a wider in is not contained',
		subs: [ w((r) => r.count.eq(3)) ],
		where: (r) => r.count.in([ 3, 4 ]),
		want: false,
	},
	{
		name: 'a different value is not contained',
		subs: [ w((r) => r.count.eq(3)) ],
		where: (r) => r.count.eq(4),
		want: false,
	},
	{
		name: 'a different field is not contained',
		subs: [ w((r) => r.count.eq(3)) ],
		where: (r) => r.big.eq(3n),
		want: false,
	},
	{
		name: 'an unrelated conjunct proves nothing',
		subs: [ w((r) => r.count.eq(3)) ],
		where: (r) => r.label.eq('x'),
		want: false,
	},
	{
		name: 'bool eq',
		subs: [ w((r) => r.flag.eq(true)) ],
		where: (r) => r.flag.eq(true),
		want: true,
	},
	{
		name: 'bool eq of the other value',
		subs: [ w((r) => r.flag.eq(true)) ],
		where: (r) => r.flag.eq(false),
		want: false,
	},
	{
		name: 'neq from an eq of another value',
		subs: [ w((r) => r.label.neq('x')) ],
		where: (r) => r.label.eq('y'),
		want: true,
	},
	{
		name: 'neq from an eq of the same value',
		subs: [ w((r) => r.label.neq('x')) ],
		where: (r) => r.label.eq('x'),
		want: false,
	},

	// Number and bigint compare by value, as the evaluator compares them.
	{
		name: 'int64 eq bigint from eq number',
		subs: [ w((r) => r.big.eq(5n)) ],
		where: cmp('big', 'eq', 5),
		want: true,
	},
	{
		name: 'int64 eq number from eq bigint',
		subs: [ rawPred('widget', cmp('big', 'eq', 5)) ],
		where: (r) => r.big.eq(5n),
		want: true,
	},
	{
		name: 'int64 range across kinds',
		subs: [ rawPred('widget', cmp('big', 'gt', 10)) ],
		where: (r) => r.big.gt(20n),
		want: true,
	},
	{
		name: 'int64 in across kinds',
		subs: [ w((r) => r.big.in([ 1n, 2n ])) ],
		where: { kind: 'in', path: [ 'big' ], values: [ 1, 2 ] },
		want: true,
	},
	{
		name: 'a fraction is no integer',
		subs: [ w((r) => r.big.eq(1n)) ],
		where: cmp('big', 'eq', 1.5),
		want: false,
	},

	// Ranges.
	{
		name: 'gte 1 implies gt 0',
		subs: [ w((r) => r.count.gt(0)) ],
		where: (r) => r.count.gte(1),
		want: true,
	},
	{
		name: 'gt 0 implies gt 0',
		subs: [ w((r) => r.count.gt(0)) ],
		where: (r) => r.count.gt(0),
		want: true,
	},
	{
		name: 'gt 0 implies gte 0',
		subs: [ w((r) => r.count.gte(0)) ],
		where: (r) => r.count.gt(0),
		want: true,
	},
	{
		name: 'gte 0 does not imply gt 0',
		subs: [ w((r) => r.count.gt(0)) ],
		where: (r) => r.count.gte(0),
		want: false,
	},
	{
		name: 'lt 5 implies lte 5',
		subs: [ w((r) => r.count.lte(5)) ],
		where: (r) => r.count.lt(5),
		want: true,
	},
	{
		name: 'lte 5 does not imply lt 5',
		subs: [ w((r) => r.count.lt(5)) ],
		where: (r) => r.count.lte(5),
		want: false,
	},
	{
		name: 'opposite sides do not imply',
		subs: [ w((r) => r.count.gt(0)) ],
		where: (r) => r.count.lt(5),
		want: false,
	},
	{
		name: 'a narrower interval is contained',
		subs: [ w((r) => and(r.count.gte(0), r.count.lte(10))) ],
		where: (r) => and(r.count.gte(2), r.count.lt(5)),
		want: true,
	},
	{
		name: 'an interval open on one side is not contained',
		subs: [ w((r) => and(r.count.gte(0), r.count.lte(10))) ],
		where: (r) => r.count.gte(2),
		want: false,
	},
	{
		name: 'eq inside a range',
		subs: [ w((r) => r.count.gt(0)) ],
		where: (r) => r.count.eq(5),
		want: true,
	},
	{
		name: 'eq on the open bound',
		subs: [ w((r) => r.count.gt(0)) ],
		where: (r) => r.count.eq(0),
		want: false,
	},
	{
		name: 'in inside a range',
		subs: [ w((r) => r.count.gt(0)) ],
		where: (r) => r.count.in([ 1, 2 ]),
		want: true,
	},
	{
		name: 'in partly outside a range',
		subs: [ w((r) => r.count.gt(0)) ],
		where: (r) => r.count.in([ 0, 2 ]),
		want: false,
	},
	{
		name: 'string range',
		subs: [ rawPred('widget', cmp('label', 'gte', 'b')) ],
		where: cmp('label', 'gt', 'c'),
		want: true,
	},
	{
		name: 'a range does not imply an eq',
		subs: [ w((r) => r.label.eq('a')) ],
		where: cmp('label', 'gt', 'a'),
		want: false,
	},

	// Strings.
	{
		name: 'a longer prefix implies a shorter one',
		subs: [ w((r) => r.label.startsWith('ab')) ],
		where: (r) => r.label.startsWith('abc'),
		want: true,
	},
	{
		name: 'a shorter prefix does not imply a longer one',
		subs: [ w((r) => r.label.startsWith('abc')) ],
		where: (r) => r.label.startsWith('ab'),
		want: false,
	},
	{
		name: 'eq implies a prefix it has',
		subs: [ w((r) => r.label.startsWith('ab')) ],
		where: (r) => r.label.eq('abz'),
		want: true,
	},
	{
		name: 'a prefix implies contains of part of it',
		subs: [ w((r) => r.label.contains('bc')) ],
		where: (r) => r.label.startsWith('abcd'),
		want: true,
	},
	{
		name: 'a suffix does not imply a prefix',
		subs: [ w((r) => r.label.startsWith('ab')) ],
		where: (r) => r.label.endsWith('ab'),
		want: false,
	},

	// Presence and repeated fields.
	{
		name: 'eq implies isSet',
		subs: [ w((r) => r.maybe.isSet()) ],
		where: (r) => r.maybe.eq('a'),
		want: true,
	},
	{
		name: 'isNotSet does not imply isSet',
		subs: [ w((r) => r.maybe.isSet()) ],
		where: (r) => r.maybe.isNotSet(),
		want: false,
	},
	{
		name: 'isNotSet implies isNotSet',
		subs: [ w((r) => r.maybe.isNotSet()) ],
		where: (r) => r.maybe.isNotSet(),
		want: true,
	},
	{
		name: 'has implies has',
		subs: [ w((r) => r.tags.has('x')) ],
		where: (r) => r.tags.has('x'),
		want: true,
	},
	{
		name: 'hasAll implies has of a member',
		subs: [ w((r) => r.tags.has('x')) ],
		where: (r) => r.tags.hasAll([ 'x', 'y' ]),
		want: true,
	},
	{
		name: 'hasAny does not imply has',
		subs: [ w((r) => r.tags.has('x')) ],
		where: (r) => r.tags.hasAny([ 'x', 'y' ]),
		want: false,
	},
	{
		name: 'hasAny implies a wider hasAny',
		subs: [ w((r) => r.tags.hasAny([ 'x', 'y', 'z' ])) ],
		where: (r) => r.tags.hasAny([ 'x', 'y' ]),
		want: true,
	},
	{
		name: 'hasAny is split across subscriptions',
		subs: [ w((r) => r.tags.has('x')), w((r) => r.tags.has('y')) ],
		where: (r) => r.tags.hasAny([ 'x', 'y' ]),
		want: true,
	},

	// Nested message paths.
	{
		name: 'nested path eq',
		subs: [ w((r) => r.settings.color.eq('red')) ],
		where: (r) => r.settings.color.eq('red'),
		want: true,
	},
	{
		name: 'another nested field is not the same path',
		subs: [ w((r) => r.settings.color.eq('red')) ],
		where: (r) => r.settings.size.eq(1),
		want: false,
	},
	{
		name: 'map entry path',
		subs: [ w((r) => r.attrs.at('k').eq('v')) ],
		where: (r) => r.attrs.at('k').eq('v'),
		want: true,
	},

	// Union of subscriptions, OR in a subscription, OR in the query.
	{
		name: 'in split across two eq subscriptions',
		subs: [ w((r) => r.count.eq(1)), w((r) => r.count.eq(2)) ],
		where: (r) => r.count.in([ 1, 2 ]),
		want: true,
	},
	{
		name: 'in with one value no subscription holds',
		subs: [ w((r) => r.count.eq(1)), w((r) => r.count.eq(2)) ],
		where: (r) => r.count.in([ 1, 2, 3 ]),
		want: false,
	},
	{
		name: 'in split across the branches of an or',
		subs: [ w((r) => or(r.count.eq(1), r.count.eq(2))) ],
		where: (r) => r.count.in([ 1, 2 ]),
		want: true,
	},
	{
		name: 'an or nested in a conjunction',
		subs: [ w((r) => and(or(r.count.eq(1), r.count.eq(2)), r.label.eq('x'))) ],
		where: (r) => and(r.label.eq('x'), r.count.in([ 1, 2 ])),
		want: true,
	},
	{
		name: 'an or nested in a conjunction, other conjunct missing',
		subs: [ w((r) => and(or(r.count.eq(1), r.count.eq(2)), r.label.eq('x'))) ],
		where: (r) => r.count.in([ 1, 2 ]),
		want: false,
	},
	{
		name: 'a query or, each branch contained',
		subs: [ w((r) => r.count.in([ 1, 2 ])) ],
		where: (r) => or(r.count.eq(1), and(r.count.eq(2), r.label.eq('x'))),
		want: true,
	},
	{
		name: 'a query or, one branch not contained',
		subs: [ w((r) => r.count.in([ 1, 2 ])) ],
		where: (r) => or(r.count.eq(1), r.label.eq('x')),
		want: false,
	},
	{
		name: 'two splits, each case in its own subscription',
		subs: [
			w((r) => and(r.count.eq(1), r.label.eq('a'))),
			w((r) => and(r.count.eq(1), r.label.eq('b'))),
			w((r) => r.count.eq(2)),
		],
		where: (r) => and(r.count.in([ 1, 2 ]), r.label.in([ 'a', 'b' ])),
		want: true,
	},

	// Key sets and holds.
	{
		name: 'key eq in the key set',
		subs: [ keys('widget', 'w1', 'w2') ],
		where: (r) => r.id.eq('w1'),
		want: true,
	},
	{
		name: 'key in inside the key set',
		subs: [ keys('widget', 'w1', 'w2') ],
		where: (r) => r.id.in([ 'w1', 'w2' ]),
		want: true,
	},
	{
		name: 'key outside the key set',
		subs: [ keys('widget', 'w1', 'w2') ],
		where: (r) => r.id.in([ 'w1', 'w3' ]),
		want: false,
	},
	{
		name: 'a key range is not a key set',
		subs: [ keys('widget', 'w1') ],
		where: { kind: 'and', conds: [ cmp('id', 'gte', 'w1'), cmp('id', 'lte', 'w1') ] },
		want: false,
	},
	{
		name: 'a non-key field is not the key',
		subs: [ keys('widget', 'w1') ],
		where: (r) => r.label.eq('w1'),
		want: false,
	},
	{
		name: 'an empty key set holds nothing',
		subs: [ keys('widget') ],
		where: (r) => r.id.eq('w1'),
		want: false,
	},
	{
		name: 'keys split across a key set and a predicate',
		subs: [ keys('widget', 'w1'), w((r) => r.id.eq('w2')) ],
		where: (r) => and(r.id.in([ 'w1', 'w2' ]), r.count.gt(0)),
		want: true,
	},

	// Windows and unbounded subscriptions.
	{
		name: 'a window never contains',
		subs: [ windowed(WidgetSchema, (r) => r.count.eq(3)) ],
		where: (r) => r.count.eq(3),
		want: false,
	},
	{
		name: 'a window beside a containing predicate',
		subs: [ windowed(WidgetSchema, (r) => r.count.gt(0)), w((r) => r.count.eq(3)) ],
		where: (r) => r.count.eq(3),
		want: true,
	},
	{
		name: 'an unbounded subscription contains everything',
		subs: [ create(SubscriptionSchema, { entity: 'widget' }) ],
		where: (r) => r.label.eq('x'),
		want: true,
	},

	// Conditions the rule does not reason about.
	{
		name: 'not in the subscription',
		subs: [ w((r) => not(r.count.eq(3))) ],
		where: (r) => r.count.eq(4),
		want: false,
	},
	{
		name: 'not in the query',
		subs: [ w((r) => r.count.neq(3)) ],
		where: (r) => not(r.count.eq(3)),
		want: false,
	},
	{
		name: 'any() in the subscription',
		subs: [ w((r) => r.members.any((m) => m.uid.eq('u'))) ],
		where: (r) => r.members.any((m) => m.uid.eq('u')),
		want: false,
	},
	{
		name: 'an unknown query conjunct only narrows',
		subs: [ w((r) => r.count.eq(3)) ],
		where: (r) => and(r.count.eq(3), r.members.any((m) => m.uid.eq('u'))),
		want: true,
	},
];

describe('subscriptionsCover', () => {
	it.each(widgetCases)('$name', ({ subs, where, want }) => {
		const got = typeof where === 'function'
			? covers(WidgetSchema, subs, where)
			: coversRaw(WidgetSchema, subs, where);
		expect(got).toBe(want);
	});

	it('compares wire paths, so a renamed field matches its subscription', () => {
		const subs = [ pred(TodoSchema, (t) => t.createdAtMs.gt(100n)) ];
		expect(covers(TodoSchema, subs, (t) => t.createdAtMs.gt(200n))).toBe(true);
		expect(covers(TodoSchema, subs, (t) => t.createdAtMs.gt(50n))).toBe(false);
	});

	it('matches a reference by its target key', () => {
		const subs = [ pred(IssueSchema, (i) => i.project.id.eq('p1')) ];
		expect(covers(IssueSchema, subs, (i) => and(i.project.id.eq('p1'), i.state.eq('open')))).toBe(
			true,
		);
		expect(covers(IssueSchema, subs, (i) => i.project.id.eq('p2'))).toBe(false);
		const both = [
			pred(IssueSchema, (i) => i.project.id.eq('p1')),
			pred(IssueSchema, (i) => i.project.id.eq('p2')),
		];
		expect(covers(IssueSchema, both, (i) => i.project.id.in([ 'p1', 'p2' ]))).toBe(true);
	});

	it('keeps a matches() conjunct as a narrowing only', () => {
		const subs = [ pred(IssueSchema, (i) => i.state.eq('open')) ];
		expect(covers(IssueSchema, subs, (i) => i.assignee.matches((a) => a.name.eq('Maya')))).toBe(
			false,
		);
		expect(
			covers(
				IssueSchema,
				subs,
				(i) => and(i.state.eq('open'), i.assignee.matches((a) => a.name.eq('Maya'))),
			),
		).toBe(true);
	});

	it('renders a composite key the way the stored key is rendered', () => {
		const subs = [ keys('pair', 'a\\/x/b') ];
		expect(covers(PairSchema, subs, (p) => and(p.ns.eq('a/x'), p.id.eq('b')))).toBe(true);
		expect(covers(PairSchema, subs, (p) => p.ns.eq('a/x'))).toBe(false);
		expect(covers(PairSchema, subs, (p) => and(p.ns.eq('a'), p.id.eq('x/b')))).toBe(false);
	});

	it('refuses a key value of another type than the key field', () => {
		expect(
			coversRaw(WidgetSchema, [ keys('widget', '5') ], {
				kind: 'cmp',
				path: [ 'id' ],
				op: 'eq',
				value: 5,
			}),
		)
			.toBe(false);
		expect(
			coversRaw(ProjectSchema, [ keys('project', 'p1') ], {
				kind: 'cmp',
				path: [ 'id' ],
				op: 'eq',
				value: 'p1',
			}),
		)
			.toBe(true);
	});

	it('refuses values of mismatched types', () => {
		const subs = [ rawPred('widget', { kind: 'cmp', path: [ 'count' ], op: 'eq', value: 3 }) ];
		expect(coversRaw(WidgetSchema, subs, { kind: 'cmp', path: [ 'count' ], op: 'eq', value: '3' }))
			.toBe(false);
		const range = [ rawPred('widget', { kind: 'cmp', path: [ 'count' ], op: 'gt', value: 0 }) ];
		expect(coversRaw(WidgetSchema, range, { kind: 'cmp', path: [ 'count' ], op: 'gt', value: 'a' }))
			.toBe(false);
	});

	it('refuses NaN, which equals nothing', () => {
		const subs = [
			rawPred('widget', { kind: 'cmp', path: [ 'count' ], op: 'eq', value: Number.NaN }),
		];
		expect(
			coversRaw(WidgetSchema, subs, { kind: 'cmp', path: [ 'count' ], op: 'eq', value: Number.NaN }),
		)
			.toBe(false);
	});

	it('refuses a string with a lone surrogate, which the server reads as U+FFFD', () => {
		const lone = '\ud800';
		const subs = [ rawPred('widget', { kind: 'cmp', path: [ 'label' ], op: 'eq', value: lone }) ];
		expect(coversRaw(WidgetSchema, subs, { kind: 'cmp', path: [ 'label' ], op: 'eq', value: lone }))
			.toBe(false);
		const pair = '😀';
		const ok = [ rawPred('widget', { kind: 'cmp', path: [ 'label' ], op: 'eq', value: pair }) ];
		expect(coversRaw(WidgetSchema, ok, { kind: 'cmp', path: [ 'label' ], op: 'eq', value: pair }))
			.toBe(true);
	});

	it('refuses text search and map fan-out paths', () => {
		const match: Cond = { kind: 'match', path: [], query: 'foo' };
		expect(coversRaw(WidgetSchema, [ rawPred('widget', match) ], match)).toBe(false);
		const fan: Cond = { kind: 'cmp', path: [ 'custom', '*', 'value' ], op: 'eq', value: 'x' };
		expect(coversRaw(WidgetSchema, [ rawPred('widget', fan) ], fan)).toBe(false);
	});

	it('ignores a subscription whose op this build does not know', () => {
		const unknown = create(SubscriptionSchema, {
			entity: 'widget',
			predicate: create(ConditionSchema, {
				kind: {
					case: 'cmp',
					value: {
						path: [ 'count' ],
						op: 99 as CmpOp,
						value: { kind: { case: 'doubleValue', value: 3 } },
					},
				},
			}),
		});
		expect(
			coversRaw(WidgetSchema, [ unknown ], { kind: 'cmp', path: [ 'count' ], op: 'eq', value: 3 }),
		)
			.toBe(false);
		expect(CmpOp.EQ).not.toBe(99);
	});

	it('splits the cases of several in conditions, and gives up past its budget', () => {
		const values = Array.from({ length: 200 }, (_, i) => i);
		const bigs = values.map(BigInt);
		const perCount = values.slice(0, 2).map((v) => w((r) => r.count.eq(v)));
		expect(covers(WidgetSchema, perCount, (r) => and(r.big.in(bigs), r.count.in([ 0, 1 ])))).toBe(
			true,
		);
		// 200 × 200 cases, each one contained, is past what one check visits.
		const perValue = values.map((v) => w((r) => and(r.count.eq(v), r.label.eq('x'))));
		expect(
			covers(WidgetSchema, perValue, (r) => and(r.big.in(bigs), r.count.in(values), r.label.eq('x'))),
		)
			.toBe(false);
	});
});

describe('queryContainmentOf', () => {
	it('is undefined for a query with no predicate', () => {
		expect(queryContainmentOf(WidgetSchema, [], undefined)).toBeUndefined();
	});

	it('answers each workspace under its own predicate', () => {
		const shared = prepareQuery(
			WidgetSchema,
			compileQuery<MessageShape<typeof WidgetSchema>>({
				where: (r) => r.count.eq(1),
			}),
		).where!;
		const own = prepareQuery(
			WidgetSchema,
			compileQuery<MessageShape<typeof WidgetSchema>>({
				where: (r) => r.count.eq(2),
			}),
		).where!;
		const q = queryContainmentOf(WidgetSchema, [], shared, new Map([ [ 'b', own ] ]))!;
		expect(q.whereIn('a')).toEqual({ kind: 'cmp', path: [ 'count' ], op: 'eq', value: 1 });
		expect(q.whereIn('b')).toEqual({ kind: 'cmp', path: [ 'count' ], op: 'eq', value: 2 });
	});
});

describe('query coverage through a client', () => {
	const newClient = () =>
		new SyncClient({
			workspaceId: 'ws1',
			kvStore: new MemoryKVStore(),
			entities: [ WidgetSchema, IssueSchema, ProjectSchema, PairSchema, UserSchema ],
			streamEnabled: false,
			pollIntervalMs: 0,
		});

	it('reports complete for a query the predicate subscription contains', async () => {
		const client = newClient();
		client.setSubscriptions([ subscription(IssueSchema, (i) => i.project.id.eq('p1')) ]);
		await client.db.issue.mutate.put({ id: 'i1', project: { id: 'p1' }, state: 'open' });

		const same = await client.db.issue.query({ where: (i) => i.project.id.eq('p1') });
		expect(same.coverage).toEqual({ complete: true, bounds: [] });
		const narrower = await client.db.issue.query({
			where: (i) => and(i.project.id.eq('p1'), i.state.eq('open')),
		});
		expect(narrower.coverage.complete).toBe(true);
		expect(narrower.map((r) => r.key)).toEqual([ 'i1' ]);

		const wider = await client.db.issue.query({ where: (i) => i.project.id.in([ 'p1', 'p2' ]) });
		expect(wider.coverage).toEqual({ complete: false, bounds: [ 'predicate' ] });
		const all = await client.db.issue.query({});
		expect(all.coverage).toEqual({ complete: false, bounds: [ 'predicate' ] });
		await client.close();
	});

	it('answers coverageOf without a read, on the client, a workspace and the entity API', async () => {
		const client = newClient();
		client.setSubscriptions([
			subscription(IssueSchema, (i) => i.project.id.eq('p1')),
			subscription(IssueSchema, (i) => i.project.id.eq('p2')),
		]);
		expect(client.coverageOf(IssueSchema, (i) => i.project.id.in([ 'p1', 'p2' ])).complete).toBe(
			true,
		);
		expect(client.ws('ws1').coverageOf(IssueSchema, (i) => i.project.id.eq('p2')).complete).toBe(
			true,
		);
		expect(client.db.issue.coverageOf((i) => i.project.id.eq('p3')).bounds).toEqual([ 'predicate' ]);
		expect(client.db.issue.coverageOf().bounds).toEqual([ 'predicate' ]);
		expect(client.coverageOf(WidgetSchema, (w) => w.id.eq('w1')).bounds).toEqual([ 'unsubscribed' ]);
		await client.close();
	});

	it('reports complete for keys a key-set subscription or a hold names', async () => {
		const client = newClient();
		client.setSubscriptions([ subscription(WidgetSchema, { keys: [ 'w1', 'w2' ] }) ]);
		expect(
			(await client.db.widget.query({ where: (w) => w.id.in([ 'w1', 'w2' ]) })).coverage.complete,
		)
			.toBe(true);
		expect((await client.db.widget.query({ where: (w) => w.id.eq('w3') })).coverage.bounds)
			.toEqual([ 'predicate' ]);

		const hold = client.db.issue.hold('i9');
		expect(client.db.issue.coverageOf((i) => i.id.eq('i9')).complete).toBe(true);
		expect((await client.db.issue.query({ where: (i) => i.id.eq('i8') })).coverage.bounds)
			.toEqual([ 'predicate' ]);
		hold.release();
		await client.close();
	});

	it('keeps the relation bound when the query crosses a reference', async () => {
		const client = newClient();
		client.setSubscriptions([
			subscription(IssueSchema, (i) => i.state.eq('open')),
			subscription(UserSchema, (u) => u.name.eq('x')),
		]);
		const rows = await client.db.issue.query({
			where: (i) => and(i.state.eq('open'), i.assignee.matches((a) => a.name.eq('Maya'))),
		});
		expect(rows.coverage).toEqual({ complete: false, bounds: [ 'relation' ] });
		await client.close();
	});

	it('re-evaluates a watched query when the subscriptions move', async () => {
		const client = newClient();
		client.setSubscriptions([ subscription(WidgetSchema, (w) => w.label.eq('a')) ]);
		const seen: boolean[] = [];
		const handle = client.db.widget.watchQuery(
			{ where: (w) => w.label.eq('a') },
			(rows) => seen.push(rows.coverage.complete),
		);
		await waitFor(() => seen.length > 0);
		expect(seen.at(-1)).toBe(true);

		client.setSubscriptions([ subscription(WidgetSchema, (w) => w.label.eq('b')) ]);
		await client.db.widget.mutate.put({ id: 'w1', label: 'a' });
		await waitFor(() => seen.at(-1) === false);
		handle.close();
		await client.close();
	});
});

async function waitFor(cond: () => boolean): Promise<void> {
	for (let i = 0; i < 100 && !cond(); i++) await new Promise((r) => setTimeout(r, 5));
	expect(cond()).toBe(true);
}
