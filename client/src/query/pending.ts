// Puts a client's unconfirmed local writes on top of a page the server
// answered (queryServer's includePending).
//
// The server's rows are what it has confirmed. The rows below are what the
// local merged view shows for every row a pending write touches; they win by
// key. A touched row is tested against the query again and placed by the
// local comparator, so the page reads as the local evaluator would read the
// same rows.

import type { DescMessage } from '@bufbuild/protobuf';

import type { Row } from '../read.js';
import type { Cond, OrderKey, PageWindow } from './ast.js';
import { compareRows, evalCond } from './evaluate.js';

/** What this client's pending writes make of the rows they touch. */
export interface PendingRows<T> {
	/**
	 * The local merged view of each row a pending write touches, by key, and
	 * undefined for a row deleted locally.
	 */
	readonly local: ReadonlyMap<string, Row<T> | undefined>;
	/**
	 * For a key with queued writes but no local view (a row this client does
	 * not hold), the server's row with those writes applied. Called only for
	 * keys that are not in `local`; returns undefined for a key no write
	 * touches.
	 */
	readonly rewrite?: (row: Row<T>) => Row<T> | undefined;
}

/** The page the server answered, as far as the merge needs it. */
export interface ServerPage<T> {
	/** The server's rows, in the query's order. */
	readonly rows: readonly Row<T>[];
	/** Whether the server holds more matches past the page's far end. */
	readonly hasMore: boolean;
	/** The query's cursor bounds, when it carried `after` or `before`. */
	readonly window?: PageWindow;
}

/**
 * The server's page with `pending` on top. A server row no pending write
 * touches is kept as it is. A touched row is replaced by its local view or
 * its rewrite, or dropped when it is deleted, no longer matches `where`, or
 * now sorts outside the page. A local row the server did not return is added
 * when it matches and sorts inside the page. The result is in `orderBy`
 * order, ties broken by key.
 *
 * The page spans from its first server row (or the start of the window) to
 * its last (or the end of the window): a bound held by a server row applies
 * only where the server holds rows beyond it, which is the far end when
 * `hasMore` is set and the near end for an `offset` or a backward page. A
 * page with an `offset` and no rows lies past the end of the matches and
 * stays empty.
 *
 * A condition the client cannot test on one row (`matches()` across a
 * reference) counts as unknown: a server row stays unless the rest of the
 * predicate rules it out, and a local row is added only when the rest of the
 * predicate admits it.
 */
export function mergePending<T>(
	page: ServerPage<T>,
	pending: PendingRows<T>,
	q: { where?: Cond; orderBy?: OrderKey[]; offset?: number },
	schema: DescMessage,
): Row<T>[] {
	const orderBy = q.orderBy ?? [];
	const { rows, hasMore, window } = page;
	const backward = window?.backward ?? false;
	const offset = q.offset ?? 0;
	if (offset > 0 && rows.length === 0) return [];
	const first = rows[0];
	const last = rows[rows.length - 1];
	const lower = backward ? (hasMore ? first : undefined) : offset > 0 ? first : undefined;
	const upper = !backward && hasMore ? last : undefined;
	const inPage = (row: Row<T>): boolean =>
		(window === undefined || window.within(row.value, row.key))
		&& (lower === undefined || compareRows(row, lower, orderBy, schema) >= 0)
		&& (upper === undefined || compareRows(row, upper, orderBy, schema) <= 0);
	const verdict = (row: Row<T>): boolean | undefined =>
		q.where === undefined ? true : evalKnown(row.value, q.where, schema);

	const out: Row<T>[] = [];
	const seen = new Set<string>();
	for (const row of rows) {
		seen.add(row.key);
		let next: Row<T> | undefined;
		if (pending.local.has(row.key)) {
			next = pending.local.get(row.key);
			if (next === undefined) continue;
		} else {
			next = pending.rewrite?.(row);
			if (next === undefined) {
				out.push(row);
				continue;
			}
		}
		if (verdict(next) === false || !inPage(next)) continue;
		out.push(next);
	}
	for (const [ key, row ] of pending.local) {
		if (row === undefined || seen.has(key)) continue;
		if (verdict(row) !== true || !inPage(row)) continue;
		out.push(row);
	}
	return out.sort((a, b) => compareRows(a, b, orderBy, schema));
}

/**
 * evalCond in three values: undefined for a condition that is not row-local
 * (a `rel` node), combined as SQL combines NULL.
 */
function evalKnown(row: unknown, cond: Cond, schema: DescMessage): boolean | undefined {
	switch (cond.kind) {
		case 'and': {
			let result: boolean | undefined = true;
			for (const c of cond.conds) {
				const v = evalKnown(row, c, schema);
				if (v === false) return false;
				if (v === undefined) result = undefined;
			}
			return result;
		}
		case 'or': {
			let result: boolean | undefined = false;
			for (const c of cond.conds) {
				const v = evalKnown(row, c, schema);
				if (v === true) return true;
				if (v === undefined) result = undefined;
			}
			return result;
		}
		case 'not': {
			const v = evalKnown(row, cond.cond, schema);
			return v === undefined ? undefined : !v;
		}
		case 'rel':
			return undefined;
		default:
			// prepareQuery admits a rel node only at the row level, so any other
			// node is row-local all the way down.
			return evalCond(row, cond, schema);
	}
}
