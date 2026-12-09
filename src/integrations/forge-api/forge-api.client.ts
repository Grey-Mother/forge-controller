import axios, { AxiosInstance, AxiosResponse } from 'axios';
import { readFile } from 'fs/promises';
import { Headers } from '../../helpers/constants';
import { logger } from '../../helpers/logger';

/**
 * forge-api is greymother-api. From its OpenAPI spec (Grey-Mother/forge `src/docs/swagger.yaml`):
 * - `GET /v1/tickets/{id}` (`getTicketById`) reads one ticket by its UUID. Only whether it exists
 *   matters here. `X-Request-Id` is required.
 * - Errors are `{ description }`. A missing ticket is a 404 with the description
 *   `Ticket '<id>' does not exist`; a malformed id is a 400 from the request validator.
 * - The spec declares no auth yet. The design has services send a Kubernetes service-account token
 *   for audience `greymother-api` as `Authorization: Bearer`; it is sent already, read from its
 *   projected file on every call so kubelet's rotation is picked up.
 *
 * Only that exact 404 counts as "not found", and only a 2xx with a JSON object as "found". forge-api
 * answers an unknown route (e.g. a base URL with a wrong path prefix) with a 404 of the same shape,
 * and an ingress with its own page: either would otherwise drop or pass every message. Everything
 * else is "unavailable": the design keeps the message for every failure except a missing ticket.
 * An id that is not a UUID is "invalid", without asking forge-api (it would only answer 400).
 */
export type TicketLookup = 'found' | 'not_found' | 'invalid' | 'unavailable';

export interface ForgeApiConfig {
  baseUrl: string;
  timeoutMs: number;
  tokenPath: string;
}

// The `format: uuid` check forge-api's request validator applies to the path id.
const UUID = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i;

type ReadToken = (path: string) => Promise<string>;

const readTokenFile: ReadToken = async (path) => {
  const token: string = (await readFile(path, 'utf8')).trim();

  // Sent as `Bearer ` it would come back as a 401 that blames forge-api, not the file.
  if (!token) throw new Error('token file is empty');

  return token;
};

export class ForgeApiClient {
  private readonly http: AxiosInstance;

  // Plain axios rather than helpers/http: that one logs request headers (the bearer token) and
  // whole response bodies at info.
  constructor(
    private readonly config: ForgeApiConfig,
    private readonly readToken: ReadToken = readTokenFile,
  ) {
    this.http = axios.create({ baseURL: config.baseUrl, validateStatus: () => true });
  }

  /**
   * `signal` cancels a lookup in flight (shutdown, rebalance): the call then rejects with the
   * signal's reason instead of answering.
   */
  async getTicket(id: string, requestId: string, signal?: AbortSignal): Promise<TicketLookup> {
    const log = { ticketId: id, requestId };

    if (!UUID.test(id)) return 'invalid';

    let token: string;

    try {
      token = await this.readToken(this.config.tokenPath);
    } catch (err) {
      logger.error({ err, ...log, tokenPath: this.config.tokenPath }, 'forge-api token unreadable');

      return 'unavailable';
    }

    // A hard deadline for the whole request; axios's own timeout only watches the socket.
    const deadline: AbortSignal = AbortSignal.timeout(this.config.timeoutMs);
    let response: AxiosResponse;

    try {
      response = await this.http.get(`/v1/tickets/${id}`, {
        headers: { Authorization: `Bearer ${token}`, [Headers.X_REQUEST_ID]: requestId },
        signal: signal ? AbortSignal.any([deadline, signal]) : deadline,
      });
    } catch (err) {
      signal?.throwIfAborted();

      // Timeout, connection refused, DNS: no answer. Never log the AxiosError itself: its config
      // carries the Authorization header. A deadline hit surfaces as axios's ERR_CANCELED.
      const { code, message } = deadline.aborted
        ? { code: 'ETIMEDOUT', message: `no answer within ${this.config.timeoutMs}ms` }
        : (err as { code?: string; message?: string });

      logger.warn({ ...log, code, message }, 'forge-api did not answer the ticket lookup');

      return 'unavailable';
    }

    const { status, data } = response;
    const description: string | undefined = errorDescription(data);

    if (status >= 200 && status < 300 && typeof data === 'object' && data !== null) return 'found';

    if (status === 404 && description === `Ticket '${id}' does not exist`) return 'not_found';

    // A 4xx (401, 403, 400, an unknown-route 404) will not fix itself: log it louder than a 5xx.
    const level = status >= 500 ? 'warn' : 'error';

    logger[level]({ ...log, status, description }, 'forge-api ticket lookup failed');

    return 'unavailable';
  }
}

// forge-api's ErrorResponse: `{ description: string }`.
function errorDescription(body: unknown): string | undefined {
  if (typeof body !== 'object' || body === null) return undefined;

  const { description } = body as { description?: unknown };

  return typeof description === 'string' ? description : undefined;
}
