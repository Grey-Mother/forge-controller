import { ForgeApiClient } from '../../src/integrations/forge-api/forge-api.client';
import http, { IncomingMessage, Server, ServerResponse } from 'http';
import { AddressInfo } from 'net';
import { mkdtempSync, writeFileSync } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';
import { vi } from 'vitest';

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
  return new ForgeApiClient(
    { baseUrl, timeoutMs: 1_000, tokenPath: '/var/run/token', ...overrides },
    async () => 'sa-token',
  );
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
  it('should GET /v1/tickets/{id} with the bearer token and X-Request-Id', async function () {
    handler = reply(200, { id: ID, key: 'GM-123' });

    await expect(client().getTicket(ID, 'station.requested-0-42')).resolves.toBe('found');
    expect(requests).toHaveLength(1);
    expect(requests[0].method).toBe('GET');
    expect(requests[0].url).toBe(`/v1/tickets/${ID}`);
    expect(requests[0].headers.authorization).toBe('Bearer sa-token');
    expect(requests[0].headers['x-request-id']).toBe('station.requested-0-42');
  });

  it("should map forge-api's missing-ticket 404 to not_found", async function () {
    handler = reply(404, { description: `Ticket '${MISSING}' does not exist` });

    await expect(client().getTicket(MISSING, 'r1')).resolves.toBe('not_found');
  });

  it("should map forge-api's unknown-route 404 to unavailable", async function () {
    // e.g. FORGE_API_URL with a wrong path prefix: same error shape, but not about the ticket.
    handler = reply(404, {
      description: `The requested endpoint 'GET /api/v1/tickets/${MISSING}' does not exist`,
    });

    await expect(client().getTicket(MISSING, 'r1')).resolves.toBe('unavailable');
    expect(logger.error).toHaveBeenCalledWith(
      expect.objectContaining({ status: 404, ticketId: MISSING }),
      'forge-api ticket lookup failed',
    );
  });

  it('should map a missing-ticket 404 for another id to unavailable', async function () {
    handler = reply(404, { description: `Ticket '${ID}' does not exist` });

    await expect(client().getTicket(MISSING, 'r1')).resolves.toBe('unavailable');
  });

  it('should map a 404 without the forge-api error body to unavailable', async function () {
    // e.g. a wrong base URL or an ingress with no route: dropping the message would be wrong.
    handler = (_req, res) => {
      res.writeHead(404, { 'Content-Type': 'text/html' });
      res.end('<html>404 Not Found</html>');
    };

    await expect(client().getTicket(ID, 'r1')).resolves.toBe('unavailable');
    expect(logger.error).toHaveBeenCalledWith(
      expect.objectContaining({ status: 404, ticketId: ID }),
      'forge-api ticket lookup failed',
    );
  });

  it.each([500, 503])('should map %i to unavailable', async function (status) {
    handler = reply(status, { description: 'Internal Server Error' });

    await expect(client().getTicket(ID, 'r1')).resolves.toBe('unavailable');
    expect(logger.warn).toHaveBeenCalledWith(
      expect.objectContaining({ status, description: 'Internal Server Error' }),
      'forge-api ticket lookup failed',
    );
  });

  it.each([401, 403])('should map %i to unavailable, logged as an error', async function (status) {
    handler = reply(status, { description: 'no' });

    await expect(client().getTicket(ID, 'r1')).resolves.toBe('unavailable');
    expect(logger.error).toHaveBeenCalledWith(
      expect.objectContaining({ status }),
      'forge-api ticket lookup failed',
    );
  });

  it('should map a timeout to unavailable', async function () {
    handler = () => {}; // never answers

    await expect(client({ timeoutMs: 50 }).getTicket(ID, 'r1')).resolves.toBe('unavailable');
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

  it('should map a refused connection to unavailable', async function () {
    const closed: Server = http.createServer();

    await new Promise<void>((resolve) => closed.listen(0, '127.0.0.1', resolve));
    const { port } = closed.address() as AddressInfo;

    await new Promise((resolve) => closed.close(resolve));

    await expect(client({ baseUrl: `http://127.0.0.1:${port}` }).getTicket(ID, 'r1')).resolves.toBe(
      'unavailable',
    );
  });

  it('should map an unreadable token to unavailable without calling forge-api', async function () {
    handler = reply(200, {});
    const noToken = new ForgeApiClient(
      { baseUrl, timeoutMs: 1_000, tokenPath: '/missing/token' },
      async () => {
        throw new Error('ENOENT');
      },
    );

    await expect(noToken.getTicket(ID, 'r1')).resolves.toBe('unavailable');
    expect(requests).toHaveLength(0);
    expect(logger.error).toHaveBeenCalledWith(
      expect.objectContaining({ tokenPath: '/missing/token' }),
      'forge-api token unreadable',
    );
  });

  it('should read the token for every call, so a rotated token is picked up', async function () {
    handler = reply(200, {});
    const readToken = vi.fn().mockResolvedValueOnce('old').mockResolvedValueOnce('new');
    const rotating = new ForgeApiClient(
      { baseUrl, timeoutMs: 1_000, tokenPath: '/var/run/token' },
      readToken,
    );

    await rotating.getTicket(ID, 'r1');
    await rotating.getTicket(ID, 'r2');
    expect(requests.map((req) => req.headers.authorization)).toEqual(['Bearer old', 'Bearer new']);
  });
  it('should never log the bearer token when forge-api does not answer', async function () {
    handler = () => {}; // never answers

    await client({ timeoutMs: 50 }).getTicket(ID, 'r1');
    await client({ baseUrl: 'http://127.0.0.1:1' }).getTicket(ID, 'r1');

    const logged: string = JSON.stringify([
      ...logger.warn.mock.calls,
      ...logger.error.mock.calls,
      ...logger.info.mock.calls,
    ]);

    expect(logger.warn).toHaveBeenCalledTimes(2);
    expect(logged).not.toContain('sa-token');
  });

  it('should read and trim the token file by default', async function () {
    handler = reply(200, {});
    const tokenPath: string = join(mkdtempSync(join(tmpdir(), 'forge-api-')), 'token');

    writeFileSync(tokenPath, 'file-token\n');
    const fromFile = new ForgeApiClient({ baseUrl, timeoutMs: 1_000, tokenPath });

    await expect(fromFile.getTicket(ID, 'r1')).resolves.toBe('found');
    expect(requests[0].headers.authorization).toBe('Bearer file-token');
  });

  it.each(['', ' \n'])(
    'should map a token file holding %j to unavailable without calling forge-api',
    async function (content) {
      handler = reply(200, {});
      const tokenPath: string = join(mkdtempSync(join(tmpdir(), 'forge-api-')), 'token');

      writeFileSync(tokenPath, content);
      const fromFile = new ForgeApiClient({ baseUrl, timeoutMs: 1_000, tokenPath });

      await expect(fromFile.getTicket(ID, 'r1')).resolves.toBe('unavailable');
      expect(requests).toHaveLength(0);
      expect(logger.error).toHaveBeenCalledWith(
        expect.objectContaining({ tokenPath }),
        'forge-api token unreadable',
      );
    },
  );

  it.each(['', '.', '..', 'GM-123', '../admin?x=1', `${ID}/x`, ` ${ID}`])(
    'should treat the id %j as invalid without calling forge-api',
    async function (id) {
      handler = reply(200, {});

      await expect(client().getTicket(id, 'r1')).resolves.toBe('invalid');
      expect(requests).toHaveLength(0);
    },
  );

  it('should accept an upper-case UUID', async function () {
    handler = reply(200, { id: ID });

    await expect(client().getTicket(ID.toUpperCase(), 'r1')).resolves.toBe('found');
  });

  it('should map a 2xx without a JSON object body to unavailable', async function () {
    // e.g. a catch-all page at a wrong base URL.
    handler = (_req, res) => {
      res.writeHead(200, { 'Content-Type': 'text/html' });
      res.end('<html>app</html>');
    };

    await expect(client().getTicket(ID, 'r1')).resolves.toBe('unavailable');
  });

  it('should map a 404 whose description is not a string to unavailable', async function () {
    handler = reply(404, { description: 1 });

    await expect(client().getTicket(ID, 'r1')).resolves.toBe('unavailable');
  });

  it('should map a 400 to unavailable, logged as an error', async function () {
    // The id is checked first, so a 400 means the request itself is wrong (a controller bug).
    handler = reply(400, { description: 'no' });

    await expect(client().getTicket(ID, 'r1')).resolves.toBe('unavailable');
    expect(logger.error).toHaveBeenCalledWith(
      expect.objectContaining({ status: 400, description: 'no' }),
      'forge-api ticket lookup failed',
    );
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
