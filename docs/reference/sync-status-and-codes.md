# Sync status and failure codes

This document describes the sync status properties, error channels, and failure codes in the TypeScript client.

## `client.status()`

`client.status()` returns a status snapshot. `client.onStatusChange(cb)` and the `onStatusChange` constructor option subscribe to status changes. Both work before `start()`.

Status properties have two scopes:

- **Account-wide**: Connectivity, sync-loop state, and schema-revision skew apply to the entire account across a single stream and server build.
- **Per-workspace**: Pending mutation counts, scope, access, and snapshot progress apply to individual workspaces. The client mirrors default workspace properties onto the top level of the status object.

For the full status object type definition, see the [client reference](typescript-client.md#sync-status).

## Where failures show up

The client reports failures and errors through specific channels based on their scope and lifecycle:

| Failure                                                                           | Channel                                                                           | Code                                                                              |
| --------------------------------------------------------------------------------- | --------------------------------------------------------------------------------- | --------------------------------------------------------------------------------- |
| A mutation was refused by application rules                                       | `onMutationRejected`                                                              | `permission_denied`, `invalid_argument`, `conflict`, or a custom application code |
| A mutation was refused by the schema's access model                               | `onMutationRejected`                                                              | `access_denied`                                                                   |
| An origin refused a mutation that a forwarding server acked                       | `onMutationRejected`, with `late: true`                                           | The origin's code                                                                 |
| The client dropped a mutation after repeated server failures                      | `onMutationRejected`                                                              | `poison_dropped`                                                                  |
| A purge operation discarded a queued mutation                                     | `onMutationRejected`, plus the `removeWorkspace` or `purgeLocalData` result       | `workspace_purged`                                                                |
| A queued mutation was written against a workspace the server deleted and restored | `onMutationRejected`                                                              | `workspace_replaced`                                                              |
| A local format upgrade could not salvage a queued mutation                        | `onMutationRejected`, plus a count in `lastError`                                 | `format_upgraded`                                                                 |
| A newer build of the client owns the local store                                  | The `StoreFormatError` that `start()` or a write rejects with                     | None                                                                              |
| A sync cycle failed                                                               | `status().lastError`                                                              | Server error code, `unavailable`, or `internal`                                   |
| A workspace queue was refused due to a mutation ID gap                            | `status().lastError`, plus a `resequence` sync event                              | `mutation_id_gap`                                                                 |
| Another writer used this client's ID                                              | `status().lastError`                                                              | `client_id_in_use`                                                                |
| A watch could not be registered                                                   | `status().lastError`                                                              | `watch_failed`                                                                    |
| A text handle could not merge remote state                                        | `TextHandle.status()`, `TextHandle.onError`                                       | `text_merge_failed`                                                               |
| The server withdrew a room                                                        | `Room.status()`, `Room.onError`                                                   | `room_dropped`                                                                    |
| A room publish message could not be sent                                          | `Room.onError`                                                                    | `room_offline`                                                                    |
| `Room.send` was called on a closed or dropped room                                | The rejected `RoomSendError`                                                      | `room_closed`, `room_dropped`                                                     |
| The server refused a blob upload                                                  | A `failed` `BlobStatus`, and the `BlobError` that `blobs.uploaded()` rejects with | `blob_refused`                                                                    |
| A blob is not on the server, or the caller cannot read it                         | The `BlobError` that `blobs.get()` rejects with                                   | `blob_unavailable`                                                                |
| Blob bytes from the server do not match the ref                                   | The `BlobError` that `blobs.get()` rejects with                                   | `blob_corrupt`                                                                    |
| A server query did not reach the server, or passed its `timeoutMs`                | The `ServerQueryError` that `queryServer()` or a server `query()` rejects with    | `unavailable`, with `reached: false`                                              |
| The server refused a server query                                                 | The `ServerQueryError` that `queryServer()` or a server `query()` rejects with    | Server error code, `permission_denied`, `invalid_argument`, or `internal`         |
| Access to a workspace was withdrawn                                               | `status().workspaces[id].access` is `'revoked'`                                   | None                                                                              |
| The caller holds no permission in a workspace yet                                 | `status().workspaces[id].access` is `'none'`                                      | None                                                                              |
| Server and client schema revisions differ                                         | `status().schemaSkew`                                                             | None                                                                              |

Failure reporting channels operate with different lifecycles:

- `onMutationRejected`: Reports per-mutation rejections. The client rolls back local mutation state before invoking the callback.
- `status().lastError`: Reports transient sync-loop errors. A successful sync cycle clears `lastError`.
- `status().workspaces[id].access` and `status().schemaSkew`: Report standing conditions that persist until the underlying condition changes.
- `TextHandle.status()` and `TextHandle.onError`: Report errors on an individual live text handle without affecting client status.
- `Room.status()`, `Room.onError`, and `RoomSendError`: Report errors on an individual open room without affecting client status.
- `BlobStatus` and `BlobError`: Report errors on an individual blob without affecting client status.
- `ServerQueryError`: Reports the failure of one server read without affecting client status. `reached` tells a server that was not reached from one that answered with an error. `query()` with `source: 'auto'` returns the local result in place of a `ServerQueryError` whose `reached` is `false`. See [`ServerQueryError`](typescript-client.md#serverqueryerror).

Workspace access has these values:

- Unset: The server has not refused the workspace.
- `'revoked'`: Terminal. The application's `CanAccessWorkspace` denied the caller, or the server deleted the workspace with `Server.DeleteWorkspace` (`workspace_access_revoked` on the wire). The client stops syncing the workspace and keeps its local rows.
- `'none'`: Not terminal. The caller holds no permission in the workspace's access model (`workspace_no_access` on the wire). The client keeps the local rows and the queue. It retries with backoff, 1 to 30 seconds apart, and immediately on `syncNow()`. When the caller loses its last permission, the pull before this response removes the read rows of the access model. `can()` then answers from an empty summary.
- `'granted'`: The server admitted the caller after `'none'`. The client syncs the workspace again, including queued writes.

Room failure codes have the following behaviors:

- `room_dropped`: Terminal. The server re-evaluates access on every heartbeat.
- If a caller holds no grant in the workspace yet, the server does not drop the room: `Room.status()` reports `'waiting'` with no error. The client retries with backoff, 1 to 30 seconds apart, and immediately when caller access in the workspace changes. The room changes to `'open'` when a grant admits the caller. The same transition occurs if the caller loses its last grant while the room is open.
- `room_offline`: Non-terminal. A publish did not reach the server. The room resends state when the stream reconnects.
- Room data is not durable, and room failure codes do not indicate data loss (see [Rooms](../explanation/rooms.md)).

Blob failure codes have the following behaviors:

- `blob_refused`: Terminal for those bytes. The server answered `InvalidArgument`, `ResourceExhausted`, `PermissionDenied` or `Unimplemented`, and `BlobError.transportCode` names which. `PermissionDenied` covers revoked access to the workspace and a refusal by the server's upload policy (`CanUploadBlob`). The code also reports queued bytes that this device lost. The client stops sending the blob and keeps its bytes in the queue. Another `put` of the same bytes queues the upload again.
- A caller that holds no permission in the workspace yet (`workspace_no_access`) gets no code: the upload stays `queued`. The client tries it again when the caller's access in the workspace changes, and with backoff, 5 seconds to 5 minutes apart.
- Every other upload failure is retried with backoff, 1 to 30 seconds apart. Each upload backs off on its own, so one upload that keeps failing does not hold back the others.
- `blob_unavailable`: Not terminal. The upload is not complete, or no row that the caller can read names the blob. A later `get()` succeeds when the upload completes.
- `blob_corrupt`: The size, the chunk hashes or a chunk from the server do not match the ref. The client does not return or cache the bytes.

A `get()` that fails for another reason, such as the network, rejects with the `ConnectError` of the request. See [Blobs](../explanation/blobs.md).

## Two codes that deliberately appear nowhere above

The client handles the following codes automatically and does not surface them directly as errors:

- **`text_full_state_required`**: Returned when a collaborative text `PATCH` delta-state fragment does not fit the row. The coordinator resends the update as a complete document. When that document is larger than `maxValueBytes`, the app gets the rejection with code `conflict` instead.
- **`text_state_stale`**: Returned when a collaborative text `PATCH` relies on state removed by compaction. The coordinator captures the field's document, re-bootstraps, and reapplies only the edits the server's document has not seen, so text other peers wrote meanwhile stays. The captured document stays in the local store until it is reapplied, so a reload or a closed tab does not lose it. Marks the stale write created are discarded. This code reaches `onMutationRejected` only when the capture finds no text to restore.

## The code vocabulary

Rejection codes are extensible strings. The client exports standard constants and union types:

- **Constants**: Named constants such as `CodeConflict` and `CodeWorkspacePurged`.
- **Types**: `RejectionCode` and `SyncErrorCode` union types. Both types widen the union with `(string & {})` to allow custom application codes while supporting autocomplete for standard codes. Use a `switch` statement with a `default` case to handle these values (see [Handle failures](../how-to/handle-failures.md)).

The `lastError.code` property contains one of the following:

- A server-specified error code.
- `unavailable`: The server is unreachable, a request timed out, or a browser fetch failed without an error reason.
- `internal`: An internal client error.

The `lastError.transportCode` property contains the underlying Connect transport code (for example, `NotFound` or `ResourceExhausted`).

## Callback isolation

Application callbacks run in isolation after the reported commit or pull completes. The client isolates the following callbacks:

- `onStatusChange`
- Watch callbacks
- `onMutationRejected`
- `onUndoChange`
- `TextHandle.subscribe`
- `onSchemaSkew`

The client logs callback exceptions to `console.error` and drops them. An exception does not fail the write, skip queued callbacks, or mark the sync cycle as errored.

If `onSchemaSkew` throws an error, the policy falls back to `'warn'`. This is the default behavior when no policy is configured.

## Related

- [Handle failures](../how-to/handle-failures.md): Guidance for handling client failures and errors.
