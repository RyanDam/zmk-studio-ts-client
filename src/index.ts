import { Request, Response, RequestResponse, Notification } from './studio';

import { get_encoder, get_decoder } from './framing';
import { RpcTransport } from './transport';

import { ErrorConditions } from './meta';
export { Request, RequestResponse, Response, Notification };
export { ErrorConditions };

export interface RpcConnection {
  label: string;
  request_response_readable: ReadableStream<RequestResponse>;
  request_writable: WritableStream<Request>;
  notification_readable: ReadableStream<Notification>;
  current_request: number;
}

interface PendingCall {
  resolve: (value: RequestResponse) => void;
  reject: (reason: unknown) => void;
}

interface ConnectionInternals {
  pending: Map<number, PendingCall>;
  writeRequest: (request: Request) => Promise<void>;
}

// Per-connection state that call_rpc needs but the public RpcConnection
// shape (consumed opaquely by apps) should not carry.
const connectionInternals = new WeakMap<RpcConnection, ConnectionInternals>();

export interface CreateRpcConnectionOpts {
  signal?: AbortSignal;
}

export function create_rpc_connection(transport: RpcTransport, opts?: CreateRpcConnectionOpts): RpcConnection {
  let { writable: request_writable, readable: byte_readable } =
    new TransformStream<Request, Uint8Array>({
      transform(chunk, controller) {
        let bytes = Request.encode(chunk).finish();
        controller.enqueue(bytes);
      },
    });

  let reqPipelineClosed = byte_readable
    .pipeThrough(new TransformStream(get_encoder()), { signal: opts?.signal })
    .pipeTo(transport.writable, { signal: opts?.signal });

  reqPipelineClosed.catch((r) => { console.log("Closed error", r); return r }).then(async (reason: any) => {
    await byte_readable.cancel();
    transport.abortController.abort(reason);
  });

  let response_readable = transport.readable
    .pipeThrough(new TransformStream(get_decoder()), { signal: opts?.signal })
    .pipeThrough(
      new TransformStream({
        transform(chunk, controller) {
          controller.enqueue(Response.decode(chunk));
        },
      }),
      { signal: opts?.signal }
    );

  let [a, b] = response_readable.tee();

  let request_response_readable = a.pipeThrough(
    new TransformStream({
      transform(chunk, controller) {
        if (chunk.requestResponse) {
          controller.enqueue(chunk.requestResponse);
        }
      },
    }),
    { signal: opts?.signal }
  );

  let notification_readable = b.pipeThrough(
    new TransformStream({
      transform(chunk, controller) {
        if (chunk.notification) {
          controller.enqueue(chunk.notification);
        }
      },
    }),
    { signal: opts?.signal }
  );

  const conn: RpcConnection = {
    label: transport.label,
    request_response_readable,
    request_writable,
    notification_readable,
    current_request: 0,
  };

  // Per-connection dispatch: ONE reader routes every response to the caller
  // waiting on its requestId. A late or unknown response is dropped; when the
  // stream ends or errors, every pending caller is rejected, so a dead
  // connection can never leave calls stranded (the old per-call reader +
  // module-global mutex did exactly that on one lost or delayed frame).
  const pending = new Map<number, PendingCall>();

  // Writes serialize per connection (one writable stream); a failed write
  // must not poison the chain for later calls.
  let writeChain: Promise<unknown> = Promise.resolve();
  const writeRequest = (request: Request): Promise<void> => {
    const run = writeChain.then(async () => {
      const writer = request_writable.getWriter();
      try {
        await writer.write(request);
      } finally {
        writer.releaseLock();
      }
    });
    writeChain = run.catch(() => undefined);
    return run;
  };

  void (async () => {
    const reader = request_response_readable.getReader();
    try {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        const waiter = pending.get(value.requestId);
        if (!waiter) continue; // late reply to a call that already gave up
        pending.delete(value.requestId);
        if (value.meta?.noResponse) {
          waiter.reject(new NoResponseError());
        } else if (value.meta?.simpleError !== undefined) {
          // IMPORTANT: GENERIC = 0 is a *valid* error and falsy. Branch on the
          // oneof presence (ts-proto leaves the arm `undefined` when the field
          // was not on the wire), never on truthiness, or generic errors get
          // silently swallowed.
          waiter.reject(new MetaError(value.meta.simpleError));
        } else {
          waiter.resolve(value);
        }
      }
      const closed = new Error('RPC connection closed');
      for (const waiter of pending.values()) waiter.reject(closed);
      pending.clear();
    } catch (e) {
      for (const waiter of pending.values()) waiter.reject(e);
      pending.clear();
    } finally {
      try {
        reader.releaseLock();
      } catch {
        // Stream already released — nothing to do.
      }
    }
  })();

  connectionInternals.set(conn, { pending, writeRequest });
  return conn;
}

export class NoResponseError extends Error {
  constructor() {
    super("No RPC response received");
    Object.setPrototypeOf(this, NoResponseError.prototype);
  }
}

export class MetaError extends Error {
  readonly condition: ErrorConditions;

  constructor(condition: ErrorConditions) {
    super("Meta error: " + condition);
    this.condition = condition;
    Object.setPrototypeOf(this, MetaError.prototype);
  }
}

export async function call_rpc(
  conn: RpcConnection,
  req: Omit<Request, 'requestId'>,
  timeoutMs?: number,
): Promise<RequestResponse> {
  const internals = connectionInternals.get(conn);
  if (!internals) {
    throw new Error('call_rpc: connection not created by create_rpc_connection');
  }

  const requestId = conn.current_request++;
  const response = new Promise<RequestResponse>((resolve, reject) => {
    internals.pending.set(requestId, { resolve, reject });
  });

  try {
    await internals.writeRequest({ ...req, requestId });
  } catch (e) {
    internals.pending.delete(requestId);
    throw e;
  }

  if (timeoutMs && timeoutMs > 0) {
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      return await Promise.race([
        response,
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            // Drop the waiter: a reply that arrives late is then discarded by
            // the dispatch loop instead of desynchronising later calls.
            internals.pending.delete(requestId);
            reject(new Error(`RPC timeout after ${timeoutMs}ms`));
          }, timeoutMs);
        }),
      ]);
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }
  return await response;
}
