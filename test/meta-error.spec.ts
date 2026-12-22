import { ReadableStream, WritableStream } from 'web-streams-polyfill';
import { call_rpc, MetaError, NoResponseError, RpcConnection } from '../src';
import { ErrorConditions } from '../src/meta';
import { Request, RequestResponse } from '../src/studio';

// Regression for the falsy-GENERIC bug: ErrorConditions.GENERIC is 0, so
// truthiness branches on meta.simpleError silently swallowed every generic
// device error. call_rpc must branch on presence (ts-proto leaves absent
// oneof arms `undefined`), not truthiness.
function fakeConn(response: RequestResponse): RpcConnection {
  return {
    label: 'test',
    request_response_readable: ReadableStream.from([response]),
    request_writable: new WritableStream<Request>({}),
    notification_readable: ReadableStream.from([]),
    current_request: 0,
  };
}

describe('call_rpc meta error handling', () => {
  it('throws MetaError for the falsy GENERIC (0) error code', async () => {
    const conn = fakeConn({
      requestId: 0,
      meta: { simpleError: ErrorConditions.GENERIC },
    });

    await expect(call_rpc(conn, {})).rejects.toBeInstanceOf(MetaError);
    await expect(call_rpc(fakeConn({
      requestId: 0,
      meta: { simpleError: ErrorConditions.GENERIC },
    }), {})).rejects.toMatchObject({ condition: ErrorConditions.GENERIC });
  });

  it('throws MetaError for non-zero error codes too', async () => {
    const conn = fakeConn({
      requestId: 0,
      meta: { simpleError: ErrorConditions.UNLOCK_REQUIRED },
    });
    await expect(call_rpc(conn, {})).rejects.toMatchObject({
      condition: ErrorConditions.UNLOCK_REQUIRED,
    });
  });

  it('throws NoResponseError when the device signals no_response', async () => {
    const conn = fakeConn({ requestId: 0, meta: { noResponse: true } });
    await expect(call_rpc(conn, {})).rejects.toBeInstanceOf(NoResponseError);
  });

  it('resolves normally when no meta was on the wire', async () => {
    const response: RequestResponse = {
      requestId: 0,
      settings: { getSettings: { bluetooth: undefined, sleep: undefined, endpoint: undefined, diagnostics: undefined } },
    };
    await expect(call_rpc(fakeConn(response), {})).resolves.toBe(response);
  });

  it('resolves when meta exists but carries no error arms', async () => {
    const response: RequestResponse = { requestId: 0, meta: {} };
    await expect(call_rpc(fakeConn(response), {})).resolves.toBe(response);
  });
});
