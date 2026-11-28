// Decides whether a query asks only for rows a subscription set provably
// syncs. A "yes" lets a bounded entity report complete coverage for that one
// query, so every rule here must be sound: a missed containment costs a
// `predicate` bound the result did not need, a wrong one tells the app that
// rows are absent when they were never synced.
//
// The reasoning is pointwise. Every leaf condition the rules accept (cmp, in,
// str, rep, present) is false on a row without a value at its path, and
// otherwise depends on that one value alone. So "q implies s" on the same
// path reduces to a question about values, and values are compared with the
// evaluator's own helpers: scalarKey gives the equality classes of
// equalsScalar, and compareValues gives the order the range operators use.
// The server's evaluator agrees with both (testdata/queryeval pins it).

import { type DescField, type DescMessage, ScalarType } from '@bufbuild/protobuf';

import type { CoverageQuery } from '../coverage.js';
import type { Subscription } from '../gen/syncplane/v1/patch_pb.js';
import { rowKey, scalarKeyString } from '../naming.js';
import type { Cond, Path, Scalar } from './ast.js';
import { compareValues, scalarKey } from './evaluate.js';
import { condFromProto } from './proto.js';
import { MAP_FAN_SEGMENT, toWirePaths } from './wire.js';

/**
 * Most conjunctions a query's `where` expands to before the check gives up.
 * Past it the predicate is read as one conjunction with its `or` nodes kept
 * whole, which can only find less containment.
 */
const MAX_QUERY_TERMS = 64;

/**
 * Most cases one check visits while it splits `in` and `hasAny` conditions
 * into single values. A query over many keys needs one case per key; past the
 * budget the check answers "not contained".
 */
const MAX_CASES = 10_000;

/**
 * What one subscription admits, in the form the check consumes: every row,
 * the rows a predicate matches, or the rows a key set names.
 */
type Admits =
	| { kind: 'all' }
	| { kind: 'predicate'; cond: Cond }
	| { kind: 'keys'; keys: ReadonlySet<string> };

/**
 * Whether every row `where` matches is a row one of `subs` syncs: the query's
 * match set is a subset of the union of what the subscriptions admit.
 *
 * `where` and every subscription predicate carry wire paths (proto field
 * names), the form subscriptions are compiled to. `subs` are the
 * subscriptions of the queried entity in one workspace; a windowed one admits
 * nothing here, because its rank cap can drop any row its predicate matches.
 * `follow` is ignored, because it only adds rows.
 *
 * The answer is conservative: false means "not proven", never "not
 * contained". Conditions the rules do not cover — `not`, `any()`, `matches()`,
 * text search, map fan-out paths — are never proven. A subscription predicate
 * that uses one is proven only through an `or` branch without it. In the
 * query they only narrow the match set, so they are ignored there.
 */
export function subscriptionsCover(
	where: Cond,
	subs: readonly Subscription[],
	keyFields: readonly DescField[],
): boolean {
	const admits: Admits[] = [];
	for (const sub of subs) {
		const a = admitsOf(sub);
		if (a === undefined) continue;
		if (a.kind === 'all') return true;
		admits.push(a);
	}
	if (admits.length === 0) return false;
	const budget = { left: MAX_CASES };
	return conjunctionsOf(where).every((conj) => covered(conj, admits, keyFields, budget));
}

/**
 * Builds the coverage rule's view of a prepared query (localName paths, after
 * prepareQuery). `predicates` replaces `where` for the workspaces it names,
 * the way a per-workspace query reads. Undefined when the query has no
 * predicate in any workspace.
 *
 * Each predicate is translated to wire paths once, on first use. A predicate
 * that does not translate reads as absent, which only withholds containment.
 */
export function queryContainmentOf(
	schema: DescMessage,
	keyFields: readonly DescField[],
	where: Cond | undefined,
	predicates?: ReadonlyMap<string, Cond>,
): CoverageQuery | undefined {
	if (where === undefined && (predicates === undefined || predicates.size === 0)) return undefined;
	const wire = new Map<Cond, Cond | null>();
	const translate = (cond: Cond | undefined): Cond | undefined => {
		if (cond === undefined) return undefined;
		let out = wire.get(cond);
		if (out === undefined) {
			try {
				out = toWirePaths(schema, { where: cond }).where ?? null;
			} catch {
				out = null;
			}
			wire.set(cond, out);
		}
		return out ?? undefined;
	};
	return {
		whereIn: (workspaceId) => translate(predicates?.get(workspaceId) ?? where),
		keyFields,
	};
}

/**
 * Subscription decodes, per subscription message. The declared ones live as
 * long as the scope that holds them; a hold's key set is rebuilt with the
 * scope, and the predicate subscription of held predicates when they change.
 * An entry goes with the old message.
 */
const admitsCache = new WeakMap<Subscription, Admits | null>();

function admitsOf(sub: Subscription): Admits | undefined {
	const cached = admitsCache.get(sub);
	if (cached !== undefined) return cached ?? undefined;
	let out: Admits | null;
	if (sub.window) out = null;
	else if (sub.keySet) out = { kind: 'keys', keys: new Set(sub.keySet.keys) };
	else if (sub.predicate) {
		try {
			out = { kind: 'predicate', cond: condFromProto(sub.predicate) };
		} catch {
			// An op this build does not know: what it admits is unknown, so
			// it proves nothing.
			out = null;
		}
	} else out = { kind: 'all' };
	admitsCache.set(sub, out);
	return out ?? undefined;
}

/**
 * The query predicate as a disjunction of conjunctions. Splitting an `or` is
 * what lets each branch be contained by a different subscription.
 */
function conjunctionsOf(where: Cond): Cond[][] {
	return expand(where) ?? [ flatten(where) ];
}

function expand(cond: Cond): Cond[][] | undefined {
	switch (cond.kind) {
		case 'or': {
			const out: Cond[][] = [];
			for (const c of cond.conds) {
				const sub = expand(c);
				if (sub === undefined) return undefined;
				out.push(...sub);
				if (out.length > MAX_QUERY_TERMS) return undefined;
			}
			return out;
		}
		case 'and': {
			let out: Cond[][] = [ [] ];
			for (const c of cond.conds) {
				const sub = expand(c);
				if (sub === undefined || out.length * sub.length > MAX_QUERY_TERMS) return undefined;
				out = out.flatMap((left) => sub.map((right) => [ ...left, ...right ]));
			}
			return out;
		}
		default:
			return [ [ cond ] ];
	}
}

/** The top-level conjuncts of a predicate, nested `and`s merged. */
function flatten(cond: Cond): Cond[] {
	return cond.kind === 'and' ? cond.conds.flatMap(flatten) : [ cond ];
}

/**
 * Whether one query conjunction is contained in the union.
 *
 * A conjunction no single subscription contains can still be contained case
 * by case: `id in [a, b]` is the union of `id eq a` and `id eq b`, and each
 * may sit in a different subscription. Splitting only ever narrows a case, so
 * a case that a subscription contained before the split stays contained.
 */
function covered(
	conj: Cond[],
	admits: readonly Admits[],
	keyFields: readonly DescField[],
	budget: { left: number },
): boolean {
	if (--budget.left < 0) return false;
	if (admits.some((a) => admitted(conj, a, keyFields))) return true;
	const at = conj.findIndex(splittable);
	if (at < 0) return false;
	return casesOf(conj[at]!).every((alt) =>
		covered([ ...conj.slice(0, at), alt, ...conj.slice(at + 1) ], admits, keyFields, budget)
	);
}

function splittable(cond: Cond): boolean {
	return cond.kind === 'in' || (cond.kind === 'rep' && cond.op === 'hasAny');
}

/** The single-value cases a splittable condition is the union of. */
function casesOf(cond: Cond): Cond[] {
	if (cond.kind === 'in') {
		return cond.values.map((value): Cond => ({ kind: 'cmp', path: cond.path, op: 'eq', value }));
	}
	if (cond.kind === 'rep' && cond.op === 'hasAny') {
		return cond.values.map((value): Cond => ({ kind: 'rep', path: cond.path, op: 'has', value }));
	}
	return [ cond ];
}

function admitted(conj: readonly Cond[], admits: Admits, keyFields: readonly DescField[]): boolean {
	switch (admits.kind) {
		case 'all':
			return true;
		case 'predicate':
			return implies(conj, admits.cond);
		case 'keys': {
			const key = rowKeyOf(conj, keyFields);
			return key !== undefined && admits.keys.has(key);
		}
	}
}

/** Whether every row matching all of `conj` matches `s`. */
function implies(conj: readonly Cond[], s: Cond): boolean {
	switch (s.kind) {
		case 'and':
			return s.conds.every((c) => implies(conj, c));
		case 'or':
			return s.conds.some((c) => implies(conj, c));
		default:
			return conj.some((q) => leafImplies(q, s));
	}
}

/**
 * The row key a conjunction pins, when it holds an `eq` on every key field and
 * each value renders the way the stored key field would. Undefined otherwise.
 */
function rowKeyOf(conj: readonly Cond[], keyFields: readonly DescField[]): string | undefined {
	if (keyFields.length === 0) return undefined;
	const parts: string[] = [];
	for (const field of keyFields) {
		let part: string | undefined;
		for (const q of conj) {
			if (q.kind !== 'cmp' || q.op !== 'eq' || q.path.length !== 1 || q.path[0] !== field.name) {
				continue;
			}
			part = keyPart(field, q.value);
			if (part !== undefined) break;
		}
		if (part === undefined) return undefined;
		parts.push(part);
	}
	return rowKey(parts);
}

const INT64_SCALARS: ReadonlySet<ScalarType> = new Set([
	ScalarType.INT64,
	ScalarType.SINT64,
	ScalarType.SFIXED64,
	ScalarType.UINT64,
	ScalarType.FIXED64,
]);

/**
 * One key field's rendered value, when `value` has a type a stored value equal
 * to it would also have. Any row the `eq` matches then holds a value that
 * renders to the same text.
 */
function keyPart(field: DescField, value: Scalar): string | undefined {
	const isEnum = field.fieldKind === 'enum';
	const scalar = field.fieldKind === 'scalar' ? field.scalar : undefined;
	if (!isEnum && scalar === undefined) return undefined;
	let fits: boolean;
	if (isEnum) fits = typeof value === 'number' && Number.isInteger(value);
	else if (scalar === ScalarType.STRING) fits = typeof value === 'string' && wellFormed(value);
	else if (scalar === ScalarType.BOOL) fits = typeof value === 'boolean';
	else if (
		scalar === ScalarType.BYTES || scalar === ScalarType.FLOAT || scalar === ScalarType.DOUBLE
	) {
		fits = false;
	} else {
		// A 64-bit field declared `jstype = JS_STRING` holds a string, and the
		// rendering parses it, so a string value is a candidate there too.
		fits = typeof value === 'bigint' || (typeof value === 'number' && Number.isInteger(value))
			|| (typeof value === 'string' && INT64_SCALARS.has(scalar!));
	}
	if (!fits) return undefined;
	try {
		return scalarKeyString(value, scalar, isEnum);
	} catch {
		return undefined;
	}
}

/** The leaf kinds whose truth depends on the value at their path alone. */
type Leaf = Extract<Cond, { kind: 'cmp' | 'in' | 'str' | 'rep' | 'present' }>;

function isLeaf(cond: Cond): cond is Leaf {
	switch (cond.kind) {
		case 'cmp':
		case 'in':
		case 'str':
		case 'rep':
		case 'present':
			return true;
		default:
			return false;
	}
}

/**
 * Whether two paths name the same value in every row. Exact segment equality
 * is enough for that; a map fan-out segment is refused because it names many
 * values at once.
 */
function samePath(a: Path, b: Path): boolean {
	if (a.length === 0 || a.length !== b.length) return false;
	for (let i = 0; i < a.length; i++) {
		if (a[i] !== b[i] || a[i] === MAP_FAN_SEGMENT) return false;
	}
	return true;
}

/** Whether every row `q` matches is matched by `s` (one leaf each). */
function leafImplies(q: Cond, s: Cond): boolean {
	if (!isLeaf(q) || !isLeaf(s) || !samePath(q.path, s.path)) return false;
	// Every leaf but isNotSet is false on a row without a value at its path.
	if (s.kind === 'present' && s.op === 'isSet') {
		return !(q.kind === 'present' && q.op === 'isNotSet');
	}
	switch (q.kind) {
		case 'cmp':
			switch (q.op) {
				case 'eq':
					return admitsValue(s, q.value);
				case 'neq':
					return s.kind === 'cmp' && s.op === 'neq' && sameValue(q.value, s.value);
				default:
					return s.kind === 'cmp' && rangeImplies(q.op, q.value, s.op, s.value);
			}
		case 'in':
			return q.values.every((v) => admitsValue(s, v));
		case 'str':
			return s.kind === 'str' && strImplies(q.op, q.value, s.op, s.value);
		case 'present':
			return s.kind === 'present' && s.op === q.op;
		case 'rep':
			return s.kind === 'rep' && repImplies(q, s);
	}
}

/**
 * Whether `s` matches every row whose value at the path equals `x` under the
 * evaluator's equality. A string, number, bigint and bool value equal to `x`
 * compares, renders and matches substrings exactly as `x` does, so testing `x`
 * itself stands for every such row.
 */
function admitsValue(s: Leaf, x: Scalar): boolean {
	switch (s.kind) {
		case 'cmp':
			switch (s.op) {
				case 'eq':
					return sameValue(x, s.value);
				case 'neq': {
					const a = valueKey(x);
					const b = valueKey(s.value);
					return a !== undefined && b !== undefined && a !== b;
				}
				default: {
					const c = order(x, s.value);
					return c !== undefined && holds(s.op, c);
				}
			}
		case 'in':
			return s.values.some((v) => sameValue(x, v));
		case 'str':
			return typeof x === 'string' && wellFormed(x) && wellFormed(s.value)
				&& strHolds(s.op, x, s.value);
		default:
			return false;
	}
}

/**
 * The equality class of a value: equal keys exactly when equalsScalar calls
 * the values equal. Undefined for a value no key decides (NaN, an infinity) and
 * for a string with a lone surrogate, which the server reads as U+FFFD.
 */
function valueKey(v: Scalar): string | undefined {
	if (typeof v === 'string' && !wellFormed(v)) return undefined;
	return scalarKey(v);
}

function sameValue(a: Scalar, b: Scalar): boolean {
	const ka = valueKey(a);
	return ka !== undefined && ka === valueKey(b);
}

/** compareValues, refused for strings the two evaluators would order apart. */
function order(a: Scalar, b: Scalar): number | undefined {
	if ((typeof a === 'string' && !wellFormed(a)) || (typeof b === 'string' && !wellFormed(b))) {
		return undefined;
	}
	return compareValues(a, b);
}

type RangeOp = 'gt' | 'gte' | 'lt' | 'lte';

function holds(op: RangeOp, c: number): boolean {
	switch (op) {
		case 'gt':
			return c > 0;
		case 'gte':
			return c >= 0;
		case 'lt':
			return c < 0;
		case 'lte':
			return c <= 0;
	}
}

/**
 * Whether the range `value qOp a` lies inside `value sOp b`: both bound the
 * same side, and `a` is at least as tight as `b`. A strict query bound reaches
 * an inclusive or strict subscription bound at the same value; an inclusive
 * one reaches only an inclusive one.
 */
function rangeImplies(qOp: RangeOp, a: Scalar, sOp: string, b: Scalar): boolean {
	const lower = (op: string) => op === 'gt' || op === 'gte';
	const upper = (op: string) => op === 'lt' || op === 'lte';
	if (!(lower(qOp) && lower(sOp)) && !(upper(qOp) && upper(sOp))) return false;
	const c = order(a, b);
	if (c === undefined) return false;
	const tight = lower(qOp) ? c : -c;
	if (tight > 0) return true;
	return tight === 0 && (qOp === 'gt' || qOp === 'lt' || sOp === 'gte' || sOp === 'lte');
}

type StrOp = 'startsWith' | 'endsWith' | 'contains';

function strHolds(op: StrOp, value: string, operand: string): boolean {
	switch (op) {
		case 'startsWith':
			return value.startsWith(operand);
		case 'endsWith':
			return value.endsWith(operand);
		case 'contains':
			return value.includes(operand);
	}
}

/**
 * Whether every string satisfying `qOp a` satisfies `sOp b`: a prefix implies
 * any shorter prefix of it and anything it contains, and the same for a suffix
 * and for a contained substring.
 */
function strImplies(qOp: StrOp, a: string, sOp: StrOp, b: string): boolean {
	if (!wellFormed(a) || !wellFormed(b)) return false;
	if (sOp === 'contains') return a.includes(b);
	return qOp === sOp && strHolds(sOp, a, b);
}

/**
 * Whether one membership condition implies another. The elements of a list
 * compare by equalsScalar, so element equality is value-key equality.
 */
function repImplies(
	q: Extract<Cond, { kind: 'rep' }>,
	s: Extract<Cond, { kind: 'rep' }>,
): boolean {
	const qValues = q.op === 'has' ? [ q.value ] : q.op === 'isEmpty' ? [] : q.values;
	const holdsAll = q.op === 'has' || q.op === 'hasAll';
	const inQ = (v: Scalar) => qValues.some((x) => sameValue(x, v));
	switch (s.op) {
		case 'isEmpty':
			return q.op === 'isEmpty';
		case 'has':
			return holdsAll && inQ(s.value);
		case 'hasAll':
			return holdsAll && s.values.every(inQ);
		case 'hasAny':
			// hasAll [x, …] holds x; hasAny X holds one of X, so all of X must
			// be in the subscription's list. hasAll of an empty list holds nothing.
			if (holdsAll) return s.values.some(inQ);
			return q.op === 'hasAny' && q.values.every((x) => s.values.some((v) => sameValue(x, v)));
	}
}

/**
 * Whether a string holds no lone surrogate. Such a string has no UTF-8 form:
 * the server compares U+FFFD where this client compares the code unit, so no
 * conclusion about it carries over to the server's verdict.
 */
function wellFormed(s: string): boolean {
	return !LONE_SURROGATE.test(s);
}

const LONE_SURROGATE = /[\ud800-\udbff](?![\udc00-\udfff])|(?<![\ud800-\udbff])[\udc00-\udfff]/;
