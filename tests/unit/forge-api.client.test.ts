import {
  ForgeApiClient,
  ForgeApiError,
  InvalidTicketIdError,
} from '../../src/integrations/forge-api/forge-api.client';
import http, { IncomingMessage, Server, ServerResponse } from 'http';
import { MockInstance, vi } from 'vitest';
import { randomUUID } from 'crypto';
import { AddressInfo } from 'net';
import { Axios } from 'axios';

// logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
const { logger } = vi.hoisted(() => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

vi.mock('../../src/helpers/logger', () => ({ logger }));

type Handler = (req: IncomingMessage, res: ServerResponse) => void;

// A stand-in forge-api on a random local port; each test sets how it answers.
let handler: Handler;
let server: Server;
let baseUrl: string;
const requests: IncomingMessage[] = [];
const ID = '35c396a1-bff2-46c2-9354-3b5216996597';
const MISSING = '7f0c1c1e-2a55-4f0b-9a35-1d2f6f0f4a10';

function reply(status: number, body?: unknown): Handler {
  return (_req, res) => {
    res.writeHead(status, { 'Content-Type': 'application/json' });
    res.end(body === undefined ? undefined : JSON.stringify(body));
  };
}

function client(overrides: { baseUrl?: string; timeoutMs?: number } = {}): ForgeApiClient {
  return new ForgeApiClient({ baseUrl, timeoutMs: 1_000, ...overrides });
}

beforeAll(async function () {
  server = http.createServer((req, res) => {
    requests.push(req);
    handler(req, res);
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
});

afterAll(async function () {
  server.closeAllConnections();
  await new Promise((resolve) => server.close(resolve));
});

beforeEach(function () {
  requests.length = 0;
  vi.clearAllMocks();
});

describe('ForgeApiClient.getTicket', function () {
  it('should GET /v1/tickets/{id} with X-Request-Id and no Authorization', async function () {
    const ticket = {
      id: ID,
      key: 'GM-123',
      title: 't',
      status: 'ready',
      repositories: [],
      tags: [],
    };

    handler = reply(200, ticket);

    await expect(client().getTicket(ID, 'station.requested-0-42')).resolves.toEqual(ticket);
    expect(requests).toHaveLength(1);
    expect(requests[0].method).toBe('GET');
    expect(requests[0].url).toBe(`/v1/tickets/${ID}`);
    expect(requests[0].headers.authorization).toBeUndefined();
    expect(requests[0].headers['x-request-id']).toBe('station.requested-0-42');
    expect(requests[0].headers['x-user-id']).toBe('*');
  });

  it("should resolve undefined for forge-api's missing-ticket 404", async function () {
    handler = reply(404, { description: `Ticket '${MISSING}' does not exist` });

    await expect(client().getTicket(MISSING, 'r1')).resolves.toBeUndefined();
  });

  it("should map forge-api's unknown-route 404 to a ForgeApiError", async function () {
    // e.g. FORGE_API_URL with a wrong path prefix: same error shape, but not about the ticket.
    handler = reply(404, {
      description: `The requested endpoint 'GET /api/v1/tickets/${MISSING}' does not exist`,
    });

    await expect(client().getTicket(MISSING, 'r1')).rejects.toBeInstanceOf(ForgeApiError);
    expect(logger.error).toHaveBeenCalledWith(
      expect.objectContaining({ status: 404, ticketId: MISSING }),
      'forge-api ticket lookup failed',
    );
  });

  it('should map a missing-ticket 404 for another id to a ForgeApiError', async function () {
    handler = reply(404, { description: `Ticket '${ID}' does not exist` });

    await expect(client().getTicket(MISSING, 'r1')).rejects.toBeInstanceOf(ForgeApiError);
  });

  it('should map a 404 without the forge-api error body to a ForgeApiError', async function () {
    // e.g. a wrong base URL or an ingress with no route: dropping the message would be wrong.
    handler = (_req, res) => {
      res.writeHead(404, { 'Content-Type': 'text/html' });
      res.end('<html>404 Not Found</html>');
    };

    await expect(client().getTicket(ID, 'r1')).rejects.toBeInstanceOf(ForgeApiError);
    expect(logger.error).toHaveBeenCalledWith(
      expect.objectContaining({ status: 404, ticketId: ID }),
      'forge-api ticket lookup failed',
    );
  });

  it.each([500, 503])('should map %i to a ForgeApiError', async function (status) {
    handler = reply(status, { description: 'Internal Server Error' });

    await expect(client().getTicket(ID, 'r1')).rejects.toBeInstanceOf(ForgeApiError);
    expect(logger.warn).toHaveBeenCalledWith(
      expect.objectContaining({ status, description: 'Internal Server Error' }),
      'forge-api ticket lookup failed',
    );
  });

  it.each([401, 403])(
    'should map %i to a ForgeApiError, logged as an error',
    async function (status) {
      handler = reply(status, { description: 'no' });

      await expect(client().getTicket(ID, 'r1')).rejects.toBeInstanceOf(ForgeApiError);
      expect(logger.error).toHaveBeenCalledWith(
        expect.objectContaining({ status }),
        'forge-api ticket lookup failed',
      );
    },
  );

  it('should map a timeout to a ForgeApiError', async function () {
    handler = () => {}; // never answers

    await expect(client({ timeoutMs: 50 }).getTicket(ID, 'r1')).rejects.toBeInstanceOf(
      ForgeApiError,
    );
    expect(logger.warn).toHaveBeenCalledWith(
      expect.objectContaining({
        ticketId: ID,
        requestId: 'r1',
        code: 'ETIMEDOUT',
        message: 'no answer within 50ms',
      }),
      'forge-api did not answer the ticket lookup',
    );
  });

  it('should map a refused connection to a ForgeApiError', async function () {
    const closed: Server = http.createServer();

    await new Promise<void>((resolve) => closed.listen(0, '127.0.0.1', resolve));
    const { port } = closed.address() as AddressInfo;

    await new Promise((resolve) => closed.close(resolve));

    await expect(
      client({ baseUrl: `http://127.0.0.1:${port}` }).getTicket(ID, 'r1'),
    ).rejects.toBeInstanceOf(ForgeApiError);
  });

  it('should never log the request config when forge-api does not answer', async function () {
    handler = () => {}; // never answers

    await expect(client({ timeoutMs: 50 }).getTicket(ID, 'r1')).rejects.toThrow(ForgeApiError);
    await expect(client({ baseUrl: 'http://127.0.0.1:1' }).getTicket(ID, 'r1')).rejects.toThrow(
      ForgeApiError,
    );

    expect(logger.warn).toHaveBeenCalledTimes(2);
    expect(JSON.stringify(logger.warn.mock.calls)).not.toContain('headers');
  });

  it.each(['', '.', '..', 'GM-123', '../admin?x=1', `${ID}/x`, ` ${ID}`])(
    'should reject the id %j as invalid without calling forge-api',
    async function (id) {
      handler = reply(200, {});

      await expect(client().getTicket(id, 'r1')).rejects.toBeInstanceOf(InvalidTicketIdError);
      expect(requests).toHaveLength(0);
    },
  );

  it('should accept an upper-case UUID', async function () {
    handler = reply(200, { id: ID });

    await expect(client().getTicket(ID.toUpperCase(), 'r1')).resolves.toEqual({ id: ID });
  });

  it('should map a 2xx without a JSON object body to a ForgeApiError', async function () {
    // e.g. a catch-all page at a wrong base URL.
    handler = (_req, res) => {
      res.writeHead(200, { 'Content-Type': 'text/html' });
      res.end('<html>app</html>');
    };

    await expect(client().getTicket(ID, 'r1')).rejects.toBeInstanceOf(ForgeApiError);
  });

  it.each([
    ['an empty object', {}],
    ['another ticket', { id: '0b7d2c1e-5f3a-4e8b-9c6d-1a2b3c4d5e6f' }],
    ['a non-string id', { id: 1 }],
  ])(
    'should map a 2xx with %s to a ForgeApiError, logged as an error',
    async function (_name, body) {
      handler = reply(200, body);

      await expect(client().getTicket(ID, 'r1')).rejects.toBeInstanceOf(ForgeApiError);
      expect(logger.error).toHaveBeenCalledWith(
        expect.objectContaining({ status: 200 }),
        'forge-api ticket lookup failed',
      );
    },
  );

  it('should map a 404 whose description is not a string to a ForgeApiError', async function () {
    handler = reply(404, { description: 1 });

    await expect(client().getTicket(ID, 'r1')).rejects.toBeInstanceOf(ForgeApiError);
  });

  it('should map a 400 to a ForgeApiError, logged as an error', async function () {
    // The id is checked first, so a 400 means the request itself is wrong (a controller bug).
    handler = reply(400, { description: 'no' });

    await expect(client().getTicket(ID, 'r1')).rejects.toBeInstanceOf(ForgeApiError);
    expect(logger.error).toHaveBeenCalledWith(
      expect.objectContaining({ status: 400, description: 'no' }),
      'forge-api ticket lookup failed',
    );
  });

  it('should put the status and description on the ForgeApiError', async function () {
    handler = reply(503, { description: 'Service Unavailable' });

    await expect(client().getTicket(ID, 'r1')).rejects.toMatchObject({
      name: 'ForgeApiError',
      details: { status: 503, description: 'Service Unavailable' },
    });
  });

  it('should reject with the abort reason when the caller cancels a lookup in flight', async function () {
    const controller = new AbortController();

    handler = () => controller.abort(); // the request arrived; cancel before any answer

    await expect(client().getTicket(ID, 'r1', controller.signal)).rejects.toHaveProperty(
      'name',
      'AbortError',
    );
    expect(logger.warn).not.toHaveBeenCalled();
  });
});

describe('ForgeApiClient.getBudget', function () {
  const FAILED: string = 'forge-api budget lookup failed';
  const NO_ANSWER: string = 'forge-api did not answer the budget lookup';

  let requestId: string;

  beforeEach(function () {
    requestId = `forge.station.requested-0-${randomUUID()}`;
  });

  it('should GET /v1/budget with X-Request-Id only', async function () {
    handler = reply(200, { month: '2026-12', spent_usd: 412.5, allowed: true });

    await expect(client().getBudget(requestId)).resolves.toEqual({ allowed: true });
    expect(requests).toHaveLength(1);
    expect(requests[0].method).toBe('GET');
    expect(requests[0].url).toBe('/v1/budget');
    expect(requests[0].headers['x-request-id']).toBe(requestId);
    expect(requests[0].headers['x-user-id']).toBeUndefined();
    expect(requests[0].headers.authorization).toBeUndefined();
  });

  it.each([
    {
      label: 'no limit set',
      body: { month: '2026-12', spent_usd: 412.5, allowed: true },
      expected: { allowed: true },
    },
    {
      label: 'the monthly limit used up',
      body: {
        month: '2026-12',
        spent_usd: 503.25,
        allowed: false,
        monthly_usd: 500,
        remaining_usd: 0,
        ticket_cap_usd: 25,
      },
      expected: { allowed: false },
    },
  ])('should resolve only allowed for a 200 with $label', async function ({ body, expected }) {
    handler = reply(200, body);

    await expect(client().getBudget(requestId)).resolves.toEqual(expected);
    expect(logger.warn).not.toHaveBeenCalled();
    expect(logger.error).not.toHaveBeenCalled();
  });

  it.each([
    { label: 'a 200 without allowed', status: 200, body: { month: '2026-12', spent_usd: 1 } },
    { label: 'a 200 with a string allowed', status: 200, body: { allowed: 'true' } },
    { label: 'a 200 with no body', status: 200, body: undefined },
    { label: 'a 400', status: 400, body: { description: 'X-Request-Id is required' } },
    { label: 'a 404', status: 404, body: { description: 'no such route' } },
  ])(
    'should reject $label with a ForgeApiError, logged as an error',
    async function ({ status, body }) {
      const description: string | undefined = body?.description;

      handler = reply(status, body);

      await expect(client().getBudget(requestId)).rejects.toMatchObject({
        name: 'ForgeApiError',
        message: FAILED,
        details: { status, description },
      });

      expect(logger.error).toHaveBeenCalledExactlyOnceWith(
        { requestId, status, description },
        FAILED,
      );
    },
  );

  it.each([
    { status: 500, description: 'Internal Server Error' },
    { status: 503, description: 'Service Unavailable' },
  ])(
    'should reject a $status with a ForgeApiError, logged as a warning',
    async function ({ status, description }) {
      handler = reply(status, { description });

      await expect(client().getBudget(requestId)).rejects.toMatchObject({
        name: 'ForgeApiError',
        message: FAILED,
        details: { status, description },
      });

      expect(logger.warn).toHaveBeenCalledExactlyOnceWith(
        { requestId, status, description },
        FAILED,
      );
    },
  );

  it('should reject a timeout with a ForgeApiError', async function () {
    handler = () => {}; // NOTE: never answers.

    await expect(client({ timeoutMs: 50 }).getBudget(requestId)).rejects.toMatchObject({
      name: 'ForgeApiError',
      message: NO_ANSWER,
      details: { code: 'ETIMEDOUT' },
    });

    expect(logger.warn).toHaveBeenCalledExactlyOnceWith(
      { requestId, code: 'ETIMEDOUT', message: 'no answer within 50ms' },
      NO_ANSWER,
    );
  });

  it('should reject a refused connection with a ForgeApiError', async function () {
    // NOTE: nothing listens on port 1, so the connection is refused.
    const refused: ForgeApiClient = client({ baseUrl: 'http://127.0.0.1:1' });

    await expect(refused.getBudget(requestId)).rejects.toMatchObject({
      name: 'ForgeApiError',
      message: NO_ANSWER,
      details: { code: 'ECONNREFUSED' },
    });

    expect(logger.warn).toHaveBeenCalledWith(
      expect.objectContaining({ requestId, code: 'ECONNREFUSED' }),
      NO_ANSWER,
    );
  });

  it('should keep the message of an error that is not from axios', async function () {
    // NOTE: the spy must exist before the client, since axios binds its methods at create time.
    const get: MockInstance = vi.spyOn(Axios.prototype, 'get');
    const error: Error = new Error('boom');

    get.mockRejectedValueOnce(error);

    try {
      await expect(client().getBudget(requestId)).rejects.toMatchObject({
        name: 'ForgeApiError',
        message: NO_ANSWER,
      });

      expect(logger.warn).toHaveBeenCalledExactlyOnceWith(
        { requestId, code: undefined, message: 'boom' },
        NO_ANSWER,
      );
    } finally {
      get.mockRestore();
    }
  });

  it('should reject with the abort reason when the caller cancels a lookup in flight', async function () {
    const controller: AbortController = new AbortController();

    handler = () => controller.abort(); // NOTE: the request arrived; cancel before any answer.

    await expect(client().getBudget(requestId, controller.signal)).rejects.toHaveProperty(
      'name',
      'AbortError',
    );

    expect(logger.warn).not.toHaveBeenCalled();
  });
});

describe('ForgeApiClient.getRun', function () {
  const REQUEST_ID: string = 'forge.station.requested-0-42';

  let ticketId: string;
  let runId: string;

  // NOTE: a ticket as forge-api answers it, with the given `runs`.
  function ticketWith(runs: unknown): object {
    const ticket: object = {
      id: ticketId,
      key: 'GM-123',
      title: 't',
      status: 'ready',
      repositories: [],
      runs,
    };

    return ticket;
  }

  beforeEach(function () {
    ticketId = randomUUID();
    runId = randomUUID();
  });

  it.each([{ status: 'running' }, { status: 'failed' }])(
    'should read a $status run from its ticket',
    async function ({ status }) {
      const other: object = { id: randomUUID(), status: 'requested' };
      const ticket: object = ticketWith([other, { id: runId, status }]);

      handler = reply(200, ticket);

      await expect(client().getRun(ticketId, runId, REQUEST_ID)).resolves.toEqual({
        id: runId,
        status,
      });

      expect(requests.map(({ url }) => url)).toEqual([`/v1/tickets/${ticketId}`]);
      expect(requests[0].headers['x-request-id']).toBe(REQUEST_ID);
    },
  );

  it('should ignore the case of the run id', async function () {
    const run: object = { id: runId, status: 'running' };
    const ticket: object = ticketWith([run]);
    const upperCaseId: string = runId.toUpperCase();

    handler = reply(200, ticket);

    await expect(client().getRun(ticketId, upperCaseId, REQUEST_ID)).resolves.toEqual(run);
  });

  it.each([
    { label: 'no runs', runs: (): object[] => [] },
    { label: 'only other runs', runs: (): object[] => [{ id: randomUUID(), status: 'running' }] },
    { label: 'only an entry that is not a run', runs: (): unknown[] => [null] },
  ])('should resolve undefined when the ticket has $label', async function ({ runs }) {
    const given: unknown = runs();
    const ticket: object = ticketWith(given);

    handler = reply(200, ticket);

    await expect(client().getRun(ticketId, runId, REQUEST_ID)).resolves.toBeUndefined();
  });

  it('should resolve undefined when the ticket is missing', async function () {
    handler = reply(404, { description: `Ticket '${ticketId}' does not exist` });

    await expect(client().getRun(ticketId, runId, REQUEST_ID)).resolves.toBeUndefined();
  });

  it.each([
    { label: 'that is not an object', entry: (): unknown => null },
    { label: 'without an id', entry: (): unknown => ({ status: 'running' }) },
    { label: 'without a status', entry: (): unknown => ({ id: randomUUID() }) },
  ])('should read the run beside an entry of another run $label', async function ({ entry }) {
    const run: object = { id: runId, status: 'running' };
    const other: unknown = entry();
    const ticket: object = ticketWith([other, run]);

    handler = reply(200, ticket);

    const reading: Promise<unknown> = client().getRun(ticketId, runId, REQUEST_ID);

    await expect(reading).resolves.toEqual(run);
    expect(logger.error).not.toHaveBeenCalled();
  });

  it.each([
    { label: 'missing', runs: (): unknown => undefined },
    { label: 'not an array', runs: (): unknown => ({}) },
  ])(
    'should reject with a ForgeApiError that names the cause when runs is $label',
    async function ({ runs }) {
      const cause: string =
        'forge-api ticket lists no runs; the run check needs a forge-api whose tickets carry `runs`';
      const given: unknown = runs();
      const ticket: object = ticketWith(given);

      handler = reply(200, ticket);

      const reading: Promise<unknown> = client().getRun(ticketId, runId, REQUEST_ID);

      await expect(reading).rejects.toBeInstanceOf(ForgeApiError);
      await expect(reading).rejects.toThrow(cause);
      expect(logger.error).toHaveBeenCalledExactlyOnceWith(
        { ticketId, runId, requestId: REQUEST_ID },
        cause,
      );
    },
  );

  it.each([
    { label: 'without the status of the run', runs: (): unknown => [{ id: runId }] },
    { label: 'with a status that is no string', runs: (): unknown => [{ id: runId, status: 1 }] },
  ])('should reject with a ForgeApiError when runs is $label', async function ({ runs }) {
    const given: unknown = runs();
    const ticket: object = ticketWith(given);

    handler = reply(200, ticket);

    const reading: Promise<unknown> = client().getRun(ticketId, runId, REQUEST_ID);

    await expect(reading).rejects.toBeInstanceOf(ForgeApiError);
    await expect(reading).rejects.toThrow('forge-api ticket has no valid runs');
    expect(logger.error).toHaveBeenCalledExactlyOnceWith(
      { ticketId, runId, requestId: REQUEST_ID },
      'forge-api ticket has no valid runs',
    );
  });

  it.each([{ status: 401 }, { status: 503 }])(
    'should reject with a ForgeApiError on a $status',
    async function ({ status }) {
      handler = reply(status, { description: 'no' });

      const reading: Promise<unknown> = client().getRun(ticketId, runId, REQUEST_ID);

      await expect(reading).rejects.toBeInstanceOf(ForgeApiError);
      await expect(reading).rejects.toMatchObject({ details: { status, description: 'no' } });
    },
  );

  it('should reject with a ForgeApiError when forge-api does not answer in time', async function () {
    handler = (): void => undefined;

    const reading: Promise<unknown> = client({ timeoutMs: 50 }).getRun(ticketId, runId, REQUEST_ID);

    await expect(reading).rejects.toBeInstanceOf(ForgeApiError);
    await expect(reading).rejects.toMatchObject({ details: { code: 'ETIMEDOUT' } });
  });

  it('should reject with the reason when the signal fires during the request', async function () {
    const controller: AbortController = new AbortController();
    const reason: Error = new Error('rebalance');

    handler = (): void => controller.abort(reason);

    await expect(client().getRun(ticketId, runId, REQUEST_ID, controller.signal)).rejects.toBe(
      reason,
    );
  });
});

describe('ForgeApiClient polling', function () {
  type LogCalls = unknown[][];

  const TOKEN: string = 'controller-token-secret';
  const RUN_CODE: string = 'a'.repeat(64);
  const MCP_CODE: string = 'b'.repeat(64);
  const RUNS_FAILED: string = 'forge-api controller runs lookup failed';
  const RUNS_NO_ANSWER: string = 'forge-api did not answer the controller runs lookup';
  const REPORT_FAILED: string = 'forge-api run report failed';
  const REPORT_NO_ANSWER: string = 'forge-api did not answer the run report lookup';

  let requestId: string;
  let runId: string;
  let ticketId: string;
  let requested: unknown[];

  function logged(): string {
    const calls: LogCalls = [logger.info, logger.warn, logger.error, logger.debug].flatMap(
      (log): LogCalls => log.mock.calls,
    );

    const text: string = JSON.stringify(calls);

    return text;
  }

  beforeEach(function () {
    requestId = randomUUID();
    runId = randomUUID();
    ticketId = randomUUID();
    requested = [{ run_id: runId, run_code: RUN_CODE, mcp_code: MCP_CODE }];
  });

  describe('getControllerRuns', function () {
    it('should send the token and the run ids', async function () {
      const other: string = randomUUID();

      handler = reply(200, { requested, ended: [other], later: true });

      const runs: unknown = await client().getControllerRuns([runId, other], TOKEN, requestId);

      expect(runs).toEqual({ requested, ended: [other] });
      expect(requests).toHaveLength(1);
      expect(requests[0].method).toBe('GET');
      expect(requests[0].url).toBe(`/v1/controller/runs?running=${runId},${other}`);
      expect(requests[0].headers).toMatchObject({
        'x-request-id': requestId,
        authorization: `Bearer ${TOKEN}`,
      });
    });

    it('should leave the query out when there are no runs', async function () {
      handler = reply(200, { requested: [], ended: [] });

      const runs: unknown = await client().getControllerRuns([], TOKEN, requestId);

      expect(runs).toEqual({ requested: [], ended: [] });
      expect(requests[0].url).toBe('/v1/controller/runs');
    });

    it.each([
      { status: 401, level: 'error' as const },
      { status: 404, level: 'error' as const },
      { status: 500, level: 'warn' as const },
    ])('should reject a $status and log no secret', async function ({ status, level }) {
      handler = reply(status, { description: 'no', requested });

      const lookup: Promise<unknown> = client().getControllerRuns([], TOKEN, requestId);

      await expect(lookup).rejects.toMatchObject({
        name: 'ForgeApiError',
        message: RUNS_FAILED,
        details: { status, description: 'no' },
      });

      const text: string = logged();

      expect(logger[level]).toHaveBeenCalledExactlyOnceWith(
        { requestId, status, description: 'no' },
        RUNS_FAILED,
      );

      expect(text).not.toContain(TOKEN);
      expect(text).not.toContain(RUN_CODE);
      expect(text).not.toContain(MCP_CODE);
    });

    it.each([
      { label: 'no body', body: undefined },
      { label: 'no ended', body: { requested: [{ run_code: RUN_CODE }] } },
      { label: 'no requested', body: { ended: [] } },
      { label: 'requested that is no list', body: { requested: {}, ended: [] } },
      { label: 'an ended id that is no string', body: { requested: [], ended: [1] } },
    ])('should reject a 200 with $label', async function ({ body }) {
      handler = reply(200, body);

      const lookup: Promise<unknown> = client().getControllerRuns([], TOKEN, requestId);

      await expect(lookup).rejects.toMatchObject({ name: 'ForgeApiError', message: RUNS_FAILED });

      const text: string = logged();

      expect(text).not.toContain(RUN_CODE);
    });

    it('should reject a timeout and log no secret', async function () {
      handler = () => {};

      const lookup: Promise<unknown> = client({ timeoutMs: 50 }).getControllerRuns(
        [],
        TOKEN,
        requestId,
      );

      await expect(lookup).rejects.toMatchObject({
        name: 'ForgeApiError',
        message: RUNS_NO_ANSWER,
        details: { code: 'ETIMEDOUT' },
      });

      const text: string = logged();

      expect(text).toContain(RUNS_NO_ANSWER);
      expect(text).not.toContain(TOKEN);
    });
  });

  describe('reportRunFailed', function () {
    const REASON: string =
      'The agent container ended without reporting: exit code 137, out of memory';

    it.each([
      { label: 'the run failed', answer: 'failed' },
      { label: 'the run had already ended', answer: 'done' },
    ])('should PATCH the run and accept a 200 when $label', async function ({ answer }) {
      let sent: string = '';

      handler = (req, res) => {
        req.on('data', (chunk: Buffer) => {
          sent += chunk.toString();
        });

        req.on('end', () => reply(200, { id: runId, status: answer })(req, res));
      };

      const report: Promise<void> = client().reportRunFailed(
        { ticketId, runId, reason: REASON },
        requestId,
      );

      await expect(report).resolves.toBeUndefined();

      const body: unknown = JSON.parse(sent);

      expect(body).toEqual({ status: 'failed', error: REASON });
      expect(requests).toHaveLength(1);
      expect(requests[0].method).toBe('PATCH');
      expect(requests[0].url).toBe(`/v1/tickets/${ticketId}/runs/${runId}`);
      expect(requests[0].headers['x-request-id']).toBe(requestId);
      expect(requests[0].headers).not.toHaveProperty('authorization');
      expect(requests[0].headers).not.toHaveProperty('x-user-id');
    });

    it.each([{ status: 404 }, { status: 409 }, { status: 503 }])(
      'should reject a $status',
      async function ({ status }) {
        handler = reply(status, { description: 'no' });

        const report: Promise<void> = client().reportRunFailed(
          { ticketId, runId, reason: REASON },
          requestId,
        );

        await expect(report).rejects.toMatchObject({
          name: 'ForgeApiError',
          message: REPORT_FAILED,
          details: { status, description: 'no' },
        });
      },
    );

    it('should reject a timeout', async function () {
      handler = () => {};

      const report: Promise<void> = client({ timeoutMs: 50 }).reportRunFailed(
        { ticketId, runId, reason: REASON },
        requestId,
      );

      await expect(report).rejects.toMatchObject({
        name: 'ForgeApiError',
        message: REPORT_NO_ANSWER,
        details: { code: 'ETIMEDOUT' },
      });
    });
  });
});
