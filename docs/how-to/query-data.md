# Querying data

This guide shows you how to query data with Syncplane in TypeScript. Use this guide to execute local queries, subscribe to live query updates, query the server directly, let the client pick local or server, paginate results, filter list fields, and run grouped aggregations.

## Prerequisites

Before querying data, ensure you have:

- An initialized `SyncClient` instance connected to your backend.
- Defined entity schemas in your project.

```ts
// Local: the synced subset, through the optimistic overlay. Offline, instant.
const open = await client.db.todo.query({
	where: (t) => and(t.completed.eq(false), t.title.contains('milk')),
	orderBy: (t) => [ t.createdAtMs.desc() ],
	limit: 20,
});

// Live: re-emitted after every commit that changes the result.
const view = client.db.todo.watchQuery(
	{ where: (t) => t.completed.eq(false) },
	render,
);
// ... view.close() when done.

// Server: everything, including rows this client never synced.
const found = await client.db.todo.queryServer({
	where: (t) => t.title.contains('milk'),
});
```

## Local queries

The `query` and `watchQuery` methods evaluate queries locally against data downloaded by partial sync and merged with pending local mutations.

To run a local query and handle partial sync coverage:

1. Call `client.db.<entity>.query()` with your query criteria:

   ```ts
   const rows = await client.db.issue.query({
   	orderBy: (i) => [ i.createdAtMs.desc() ],
   });
   if (!rows.coverage.complete) {
   	const all = await client.db.issue.queryServer({/* ... */});
   }
   ```

2. Inspect the `rows.coverage` property before treating an empty result as missing data:
   - If `coverage.complete` is `false`, the client holds only a subset of rows. Fetch missing rows from the server with `queryServer()`, or let the client decide with `source: 'auto'` (see [Choose local or server automatically](#choose-local-or-server-automatically)).
   - If `coverage.hydrating` is `true`, rows are downloading in the client's initial snapshot. Display a loading indicator instead of sending a server request. The flag clears when the snapshot finishes loading.

For more information, see [Sync only part of a workspace](partial-sync.md) and [Partial sync and coverage](../explanation/partial-sync-and-coverage.md).

## Server queries

Use `queryServer` to send a query to the server `Query` RPC. Use this method to access rows that the client did not sync, such as when searching the full dataset or opening an entity ID not present in the local view.

To execute a server query:

1. Call `client.db.<entity>.queryServer()` with your query and, optionally, read options:

   ```ts
   const hits = await client.db.note.queryServer(
   	{ where: (n) => n.match(search), orderBy: (n) => [ n.updatedAt.desc() ] },
   	{ includePending: true, timeoutMs: 5_000 },
   );
   ```

2. Process the returned results. `hits.source` is `'server'`.

Server queries have the following characteristics:

- Results reflect server state. They are not stored locally and do not trigger watchers.
- Results exclude local writes that the server has not confirmed, unless you set `includePending` (see [Show your own unpushed writes](#show-your-own-unpushed-writes)).
- One call returns one page. A query without `limit` gets the server's maximum page size (`MaxQueryRows`, 1024 by default). Read `hasMore` to know if rows remain, or set `all` (see [Read every page](#read-every-page)).
- Network connectivity is required.
- Read filters always apply on the server.
- Queries without a supporting index perform a full entity scan on the server, bounded in memory to the page size. Prefer selective predicates over deep pagination.

### Set a time limit or cancel

To stop a server read that takes too long, or that the user no longer needs:

1. Pass `timeoutMs` to limit the time of the whole read, in milliseconds. When the time passes, the client cancels the request and the read rejects with a `ServerQueryError` whose `reached` is `false`.
2. Pass an `AbortSignal` as `signal` to cancel the read yourself. When the signal aborts, the client cancels the request and the read rejects with `signal.reason`, as `fetch` does:

   ```ts
   const controller = new AbortController();
   onUnmount(() => controller.abort());
   const rows = await client.db.issue.queryServer(q, {
   	signal: controller.signal,
   	timeoutMs: 3_000,
   });
   ```

Do not wrap a server read in `Promise.race` with a timer. The race does not stop the request.

### Tell "not reached" from "refused"

A server read that fails rejects with a `ServerQueryError`. Read `reached` to decide what to do:

```ts
try {
	return await client.db.issue.queryServer(q, { timeoutMs: 3_000 });
} catch (err) {
	if (err instanceof ServerQueryError && !err.reached) {
		// Offline, refused connection, or timed out: show the local rows.
		return await client.db.issue.query(q);
	}
	throw err; // The server answered with an error, such as permission_denied.
}
```

- `reached: false`: no answer came from the server. `code` is `unavailable`. `transportCode` is `Unavailable`, `DeadlineExceeded`, `Canceled` or `Unknown`, or absent for a network failure without a Connect code.
- `reached: true`: the server answered with an error. `code` is the server's code, for example `workspace_access_revoked`, or `permission_denied`, `invalid_argument` or `internal`. `transportCode` is the Connect code name.

`query` with `source: 'auto'` does this fallback for you.

### Read every page

To read all matching rows in one call, set `all`:

```ts
const every = await client.db.issue.queryServer(
	{
		where: (i) => i.project.id.eq(projectId),
		orderBy: (i) => [ i.createdAtMs.desc() ],
		limit: 200,
	},
	{ all: true, timeoutMs: 10_000 },
);
// every.hasMore === false and every.coverage.complete === true
```

- The client sends one request per page and starts each page after the last row of the page before.
- `limit` is the size of each page. Without `limit`, each page has the server's maximum size.
- `after` sets where the read starts. `offset` and `before` are refused, because each one names a single page.
- `timeoutMs` and `signal` apply to the whole read, not to each page.
- Without `orderBy`, the pages are in key order.

The rows of all pages are in memory at the same time. For a large result, page with cursors and process each page.

### Show your own unpushed writes

A server read does not see the writes this client has queued but the server has not confirmed. Without help, search results and reference lists show the old values until the push completes. To put those writes on top of the server's rows, set `includePending`:

```ts
const rows = await client.db.block.queryServer(
	{ where: (b) => b.text.contains('todo') },
	{ includePending: true },
);
```

The client then changes the result as follows:

- A row that a local write changed takes the value that a local read shows, with the same `version` and `hidden`. It stays only if it still matches the query.
- A row deleted locally is removed.
- A row created locally, or changed so that it now matches, is added.
- The rows are sorted again in the query's order.

Limits:

- With `all`, the result is exact. On a page cut by `limit`, a local row is added only if it sorts between the first and the last row of the page, so a page can hold more or fewer rows than `limit`. `startCursor` and `endCursor` stay the server's, so the next page starts where the server's page stopped.
- A row this client holds shows its local value. Server changes to that row that the client has not pulled yet do not show.
- A PATCH of a row that this client does not hold is applied to the row that the server returns. If the PATCH makes such a row match a query that it did not match before, the client cannot add it, because the server did not return it.
- A `matches()` condition across a reference cannot be tested on the client. A returned row stays unless the rest of the predicate rules it out. A local row is added only if the rest of the predicate admits it.
- `total` counts the rows returned. Facet counts are the server's.

## Choose local or server automatically

`query` takes a `source` option. The default is `'local'`, which reads the local store.

- `'server'`: reads the server, with `includePending` set, so that your own writes show.
- `'auto'`: reads locally when the local store holds every row that the query can match (the same check that `coverageOf` makes). Otherwise it reads the server as `'server'` does. When the client is offline, or the server is not reached, it returns the local result. A server error still rejects.

To use it:

1. Pass `source: 'auto'` and a time limit for the server read:

   ```ts
   const blocks = await client.db.block.query(
   	{ where: (b) => b.page.id.eq(pageId) },
   	{ source: 'auto', timeoutMs: 2_000 },
   );
   ```

2. Read `blocks.source` to know which store answered (`'local'` or `'server'`).
3. Read `blocks.coverage.complete` to know if the result can be missing rows. A local result after a failed server read has `complete: false`.

"Offline" means that sync was started, `status().online` is `false` and `status().lastError` is set. Then `'auto'` does not send a request. Before `start()`, `'auto'` tries the server.

A server read from `query` returns one page, like `queryServer` without `all`. `include` resolves references from the local store, also for rows from the server.

## Paging

To page through results, use `after` and `before` cursors instead of `offset`. Keyset cursors represent a fixed position in the sort order. They prevent skipped or duplicated rows when rows are inserted concurrently.

To paginate query results:

1. Pass a `limit` and an optional `after` cursor to `client.db.<entity>.query()` or `client.db.<entity>.queryServer()`:

   ```ts
   let after: QueryCursor | undefined;
   for (;;) {
   	const page = await client.db.issue.query({
   		orderBy: (i) => [ i.createdAtMs.desc() ],
   		limit: 50,
   		after,
   	});
   	render(page);
   	if (!page.hasMore) break;
   	after = page.endCursor;
   }
   ```

2. Read pagination metadata from the result object:
   - `startCursor`: The cursor for the first item in the page. Pass this as `before` to navigate backward.
   - `endCursor`: The cursor for the last item in the page. Pass this as `after` to navigate forward.
   - `hasMore`: A boolean indicating whether more rows remain in the traversal direction.
   - `total`: The total count of matching rows.

3. To step backward, pass `startCursor` to `before`. The `limit` option counts backward and returns the preceding page.
4. To query a bounded range, provide both `after` and `before`. The `total` property counts matches within that range.
5. If your UI does not need the total count, set `total: false` in the query options to skip the count calculation and improve performance on large datasets.

Cursors are base64url-encoded strings suitable for URLs and JSON serialization. When using cursors:

- A cursor is tied to the entity and sort order under which it was issued. Replaying a cursor with a different `orderBy` clause produces an error.
- Both `query` and `queryServer` accept and emit the same cursors.
- Use `offset` only when you must jump to an arbitrary position in the result set. The server caps `offset` at `MaxQueryOffset`.
- Do not combine `offset` with `after` or `before`. Specifying both causes the query to fail.

## Paging a live result

The `offset` and `limit` options inside a query remain fixed for the lifetime of a watch. To page through live query results, pass a `window` option and adjust it dynamically.

To paginate a live query:

1. Initialize a watch query with a `window` object that contains `offset` and `limit`:

   ```ts
   const view = client.db.todo.watchQuery(
   	{ orderBy: (t) => [ t.createdAtMs.desc() ] },
   	(rows) => paint(rows, rows.total),
   	{ window: { offset: 0, limit: 50 } },
   );
   onScroll((first) => view.setWindow({ offset: first, limit: 50 }));
   ```

2. Call `view.setWindow({ offset, limit })` to update the visible slice as the user navigates.
3. Call `view.setWindow({})` to deliver all matching rows without slicing.
4. Call `view.close()` to stop watching when finished.

The watch maintains the complete matching result set in memory. Calling `setWindow` slices the in-memory set without re-executing a database read, and `rows.total` reports the total number of matched rows.

You can combine cursors with a window. The `after` and `before` cursors constrain which rows match the query, while `window` slices the resulting subset by rank.

## Filtering on a list

To filter by repeated scalar fields or message lists, use list operators in your `where` clause.

### Filtering repeated scalar fields

For repeated scalar fields, use `has`, `hasAny`, `hasAll`, or `isEmpty`:

1. Define the repeated field in your schema. Mark it with `indexed: true` for efficient range queries:

   ```proto
   repeated string labels = 10 [(syncplane.v1.field_behavior) = { indexed: true }];
   ```

2. Query using `has` or related operators:

   ```ts
   await client.db.issue.query({ where: (i) => i.labels.has('bug') });
   ```

### Filtering repeated message lists

For lists of messages or to-many references, use `any()` to scope conditions to a single element:

1. Use `any()` in the `where` predicate:

   ```ts
   await client.db.issue.query({
   	where: (i) => i.assignees.any((a) => a.id.eq('maya')),
   });
   await client.db.order.query({
   	where: (o) => o.lineItems.any((li) => and(li.sku.eq('A-1'), li.qty.gt(3))),
   });
   ```

2. When querying reference lists, address only key fields on the target stub. Accessing non-key fields throws an error. The engine automatically indexes reference fields.

3. For other message lists, declare a composite index that specifies the element field path:

   ```proto
   index: {
   	name: "by_sku"
   	key: [ { path: "line_items.sku" } ]
   }
   ```

Composite indexes over list fields fan out by storing one entry per element. When an equality filter pins the list element, the index supplies the remaining sort order, such as `{ key: [ { path: "labels" }, { path: "rank" desc: true } ] }`. Each index can contain only one list field.

## Facets next to a list — a filter sidebar

To display per-value counts beside the list they filter, pass `facets` in your query options. The counts fold from the matching rows that the query reads. A live query keeps the counts current from the rows changed by each commit without running a separate read.

To add facets to a query:

1. Define facet axes by passing field selectors to the `facets` option in `client.db.<entity>.query()`:

   ```ts
   const tasks = await client.db.task.query({
   	where: (t) => t.completed.eq(false),
   	orderBy: (t) => [ t.dueAt.asc() ],
   	limit: 50,
   	facets: { area: (t) => t.area.id, status: (t) => t.status },
   });
   tasks.facets.area;
   // [{ value: 'a1', count: 4, workspaceId: 'team' }, { value: 'a7', count: 1, workspaceId: 'team' }]
   ```

2. Read the facet groups from `result.facets.<axisName>`. Each axis contains an array of `FacetGroup` objects sorted in ascending value order, with any missing values placed last.

3. In React applications, pass `facets` to `useQuery` or `useQueryAll`:

   ```tsx
   function Sidebar() {
   	const tasks = db.task.useQueryAll({
   		where: (t) => t.completed.eq(false),
   		facets: { area: (t) => t.area.id },
   	}, { workspaces: followed });
   	const areas = db.area.useRowsAll(
   		tasks.facets.area.map((g) => ({
   			workspaceId: g.workspaceId!,
   			key: String(g.value),
   		})),
   	);
   	// Render one filter entry per area, with its count beside the area's name.
   }
   ```

   While the query loads, every axis in `facets` is present as an empty array.

4. For rows not synced locally, pass `facets` to `queryServer`. The server folds facet counts during the walk that answers the page.

When using facets:

- Counts describe the match set, not the page. The counts sum to `total` regardless of `offset` or `limit`. When you provide cursor bounds (`after` or `before`), the counts cover only rows within those bounds.
- Cross-workspace queries key groups by workspace and value by default. To count a value that is identical across workspaces (such as a status string) in a single bucket across workspaces, set `perWorkspace: false` on the axis:

  ```ts
  facets: { status: { by: (t) => t.status, perWorkspace: false } }
  ```

- A repeated field path counts once per element. Rows with no value for the field form a group with `value: undefined`. Values not held by any matching row are omitted rather than reported as zero. Join these counts against your domain values.
- A one-shot query with facets reads every matching row rather than only the requested page. An index still narrows which rows are read.
- For entities too large to hold as a list, or when you need counts without displaying rows, use grouped reads (`groupCount` or `distinct`). Grouped reads answer from an index without reading rows.

## Counting per value — badges, facets, dropdowns

To calculate aggregation counts or extract unique values for badges, facet filters, and dropdown menus, use `groupCount` and `distinct`.

To count or list distinct values:

1. Call `client.db.<entity>.groupCount()` to group matching records and return counts per value:

   ```ts
   // One badge per status, under the filter the board is showing.
   const byStatus = await client.db.issue.groupCount({
   	by: (i) => i.status,
   	where: (i) => i.projectId.eq(projectId),
   });
   // [ { value: 'done', count: 12 }, { value: 'open', count: 4 } ]

   // The assignees this project actually has — before any of them is counted.
   const assignees = await client.db.issue.distinct({
   	by: (i) => i.assignee.id,
   	where: (i) => i.projectId.eq(projectId),
   });
   ```

2. For React applications, use the `useGroupCount` hook:

   ```tsx
   function StatusBadges({ projectId }: { projectId: string }) {
   	const counts = sync.db.issue.useGroupCount({
   		by: (i) => i.status,
   		where: (i) => i.projectId.eq(projectId),
   	});
   	// Zero-count columns come from YOUR domain, not from the read: a status no
   	// row holds is absent rather than 0.
   	return STATUSES.map((s) => (
   		<Badge
   			key={ s }
   			label={ s }
   			count={ counts.find((g) => g.value === s)?.count ?? 0 }
   		/>
   	));
   }
   ```

3. If you need counts over rows not synced locally, call `groupCountServer` or `distinctServer`.

When using grouped reads:

- A repeated `by` path counts memberships rather than rows. An issue with two labels increments both label counts.
- Results return in ascending value order. Rows without a value (`value: undefined`) appear last. The `limit` option truncates from the beginning of this order.
- Declare composite indexes matching `[eq-filter fields…, groupPath, …]` to allow the query planner to perform index skip-scans instead of scanning all rows. For more information, see [Grouped reads](../explanation/grouped-reads.md).

## The first rows of each group — column previews, top-N

To retrieve the top rows of each partition (for example, displaying the first twenty cards in each board column), use `groupRows`.

To fetch the first rows for each group:

1. Call `client.db.<entity>.groupRows()` specifying `by`, `orderBy`, `perGroup`, and any `where` filter:

   ```ts
   const columns = await client.db.issue.groupRows({
   	by: (i) => i.status,
   	orderBy: (i) => [ i.rank.asc() ],
   	perGroup: 20,
   	where: (i) => i.projectId.eq(projectId),
   });
   // [ { value: 'done', rows: [ …20 issues… ], total: 41, hasMore: true }, … ]
   ```

2. For React applications, use `useGroupRows`. For server-side execution across unsynced data, call `groupRowsServer`.
3. Inspect the returned group objects:
   - `rows`: The array of entity records up to `perGroup` items.
   - `total`: The total count of matching rows in that group.
   - `hasMore`: A boolean indicating whether additional rows exist in that group.

To optimize grouped row queries:

- Set `total: false` when your UI displays rows without count badges, skipping the full count traversal.
- Define a composite index where components following the grouping path match the `orderBy` clause:

  ```proto
  index: {
    name: "by_status_rank"
    key: [ { path: "status" }, { path: "rank" } ]
  }
  ```

- If you use a repeated `by` path, an entity appears in each group that corresponds to its elements.

## Confirming the result

To verify that your query works as expected:

1. Confirm that the returned data matches your query filters and ordering criteria.
2. For local queries, check `rows.coverage.complete` to ensure that partial sync returned complete data.
3. For live queries (`watchQuery` or React hooks), mutate an entity record and verify that your callback or UI component re-renders with updated data.
4. To check whether a query used an index or scanned records, inspect the `onSyncEvent` telemetry handler:

   ```ts
   const client = new SyncClient({
   	url,
   	entities,
   	onSyncEvent: (e) => {
   		if (e.type === 'query' && e.declined) {
   			metrics.increment('query.scan', 1, {
   				entity: e.entity,
   				reason: e.declined,
   			});
   		}
   	},
   });
   ```

## Related

- [Secondary indexes](../reference/proto-options.md#secondary-indexes)
- [Limits and trade-offs](../explanation/limits-and-trade-offs.md)
- [TypeScript client API](../reference/typescript-client.md#queries) — Full operator reference per field type.
- [Grouped reads](../explanation/grouped-reads.md) — How skip-scans and grouped aggregations operate.
- [Query from server-side code](server-side-queries.md) — Go query equivalents.
- [Partial sync and coverage](../explanation/partial-sync-and-coverage.md) — Coverage models and sync boundaries.
