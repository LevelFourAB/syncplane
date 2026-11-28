import { Code, ConnectError } from '@connectrpc/connect';

import {
	CodeInternal,
	CodeInvalidArgument,
	CodePermissionDenied,
	CodeUnavailable,
	ErrorCodeMetadataKey,
} from './codes.js';

/** Options for a read that goes to the server (see SyncClient.queryServer). */
export interface ServerReadOptions {
	/**
	 * Cancels the read. When it aborts, the read rejects with `signal.reason`
	 * (an `AbortError` `DOMException` unless the caller gave another reason),
	 * as `fetch` does, and not with a {@link ServerQueryError}. A signal that
	 * is already aborted rejects before a request is sent.
	 */
	signal?: AbortSignal;
	/**
	 * Time limit for the whole read in milliseconds, every page of an `all`
	 * read included. When it expires the request is cancelled and the read
	 * rejects with a {@link ServerQueryError} whose `reached` is false and
	 * whose `transportCode` is `DeadlineExceeded`. Zero or a negative value
	 * sets no limit.
	 *
	 * @defaultValue no limit
	 */
	timeoutMs?: number;
}

/** Options for `queryServer`. */
export interface ServerQueryOptions extends ServerReadOptions {
	/**
	 * Reads every matching row: the client asks for page after page, each
	 * one starting after the last, until the server reports no more. The
	 * result has `hasMore: false` and complete coverage.
	 *
	 * `limit` is then the size of each page, and the server's own maximum
	 * page size when absent. `after` is where the read starts. A query
	 * carrying `offset` or `before` is refused with an `Error`, since both
	 * name a single page.
	 *
	 * @defaultValue false
	 */
	all?: boolean;
	/**
	 * Puts this client's local writes that the server has not confirmed on
	 * top of the server's rows, so the result shows them as a local read
	 * would. A row a local write changed takes the value the local store
	 * shows, a row deleted locally is removed, and a row created locally is
	 * added; each one stays only when it still matches the query.
	 *
	 * See {@link SyncClient.queryServer} for the limits of a single page.
	 *
	 * @defaultValue false
	 */
	includePending?: boolean;
}

/**
 * A server read that failed: the server was not reached, or it answered
 * with an error.
 *
 * `reached` tells the two apart. A read that was not reached can work when
 * it is tried again, and a local read is the fallback. A read the server
 * answered fails the same way until the query or the caller's access
 * changes.
 */
export class ServerQueryError extends Error {
	/**
	 * False when no answer came from the server: the connection failed, the
	 * server was unavailable, or the read took longer than `timeoutMs`.
	 */
	readonly reached: boolean;
	/**
	 * `unavailable` when `reached` is false. Otherwise the code the server
	 * tagged its answer with (see ErrorCodeMetadataKey), such as
	 * `workspace_access_revoked`; else `permission_denied` or
	 * `invalid_argument` for those Connect codes, and `internal` for all
	 * other codes.
	 */
	readonly code: string;
	/**
	 * The Connect code name of the failure (for example `InvalidArgument` or
	 * `DeadlineExceeded`). Absent for a network failure that has no Connect
	 * code.
	 */
	readonly transportCode?: string;
	readonly workspaceId: string;
	/** The entity the query read, by its full proto name. */
	readonly entity: string;

	constructor(
		message: string,
		info: {
			reached: boolean;
			code: string;
			workspaceId: string;
			entity: string;
			transportCode?: string;
			cause?: unknown;
		},
	) {
		super(message, info.cause === undefined ? undefined : { cause: info.cause });
		this.name = 'ServerQueryError';
		this.reached = info.reached;
		this.code = info.code;
		this.workspaceId = info.workspaceId;
		this.entity = info.entity;
		if (info.transportCode !== undefined) this.transportCode = info.transportCode;
	}
}

/**
 * Converts the failure of a server read into what the read rejects with: the
 * caller's abort reason when its signal aborted, a ServerQueryError for a
 * transport or server failure, and any other error unchanged.
 */
export function serverQueryFailure(
	err: unknown,
	signal: AbortSignal | undefined,
	where: { workspaceId: string; entity: string },
): unknown {
	if (signal?.aborted) return abortReason(signal);
	if (err instanceof ServerQueryError) return err;
	if (err instanceof ConnectError) {
		const reached = !notReached(err);
		const tagged = err.metadata.get(ErrorCodeMetadataKey);
		return new ServerQueryError(err.rawMessage, {
			reached,
			code: !reached ? CodeUnavailable : tagged ?? answeredCode(err.code),
			transportCode: Code[err.code],
			cause: err,
			...where,
		});
	}
	// A fetch that never got a response rejects with a TypeError, which a
	// custom transport or interceptor can let through unwrapped.
	if (err instanceof TypeError) {
		return new ServerQueryError(err.message, {
			reached: false,
			code: CodeUnavailable,
			cause: err,
			...where,
		});
	}
	return err;
}

/** The failure a read rejects with when its own deadline passes between pages. */
export function deadlineFailure(where: { workspaceId: string; entity: string }): ServerQueryError {
	return new ServerQueryError('the server read timed out', {
		reached: false,
		code: CodeUnavailable,
		transportCode: Code[Code.DeadlineExceeded],
		...where,
	});
}

/** What an aborted signal rejects with, as connect-es and fetch report it. */
export function abortReason(signal: AbortSignal): unknown {
	if (signal.reason !== undefined) return signal.reason;
	const err = new Error('This operation was aborted');
	err.name = 'AbortError';
	return err;
}

/**
 * Whether a Connect failure means no answer came from the server.
 *
 * Unknown is what connect-web makes of a fetch that failed (DNS, a refused
 * connection, CORS), but it is also what a Go handler's untyped error
 * becomes. Only the second one carries response headers, so the metadata
 * tells them apart. Canceled without the caller's signal is a request the
 * transport gave up on, not an answer.
 */
function notReached(err: ConnectError): boolean {
	switch (err.code) {
		case Code.Unavailable:
		case Code.DeadlineExceeded:
		case Code.Canceled:
			return true;
		case Code.Unknown: {
			let answered = false;
			err.metadata.forEach(() => {
				answered = true;
			});
			return !answered;
		}
		default:
			return false;
	}
}

function answeredCode(code: Code): string {
	switch (code) {
		case Code.PermissionDenied:
			return CodePermissionDenied;
		case Code.InvalidArgument:
			return CodeInvalidArgument;
		default:
			return CodeInternal;
	}
}
