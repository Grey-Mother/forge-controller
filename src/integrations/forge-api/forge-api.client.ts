import axios, { AxiosInstance, AxiosResponse } from 'axios';
import { readFile } from 'fs/promises';
import { Headers } from '../../helpers/constants';
import { logger } from '../../helpers/logger';

/**
 * forge-api is greymother-api. From its design ("GreyMother API Design", #api):
 * - `GET /v1/tickets/{key}` reads one ticket. Only whether it exists matters here.
 * - Services authenticate with a Kubernetes service-account token for audience `greymother-api`
 *   (checked with TokenReview), sent as `Authorization: Bearer`. The token is a projected volume
 *   that kubelet rotates, so it is read from its file on every call.
 * - Every route takes `X-Request-Id`. Errors are `{ code, description, more_info }`.
 *
 * Only a 404 that carries that error body counts as "not found", and only a 2xx with a JSON object
 * as "found": anything else at that status comes from something in front of forge-api (a wrong
 * base URL, an ingress with no route), and would otherwise drop or pass every message. Everything
 * else is "unavailable": the design keeps the message for every failure except a missing ticket.
 * A key that cannot name a ticket is "invalid", without asking forge-api.
 */
export type TicketLookup = 'found' | 'not_found' | 'invalid' | 'unavailable';

export interface ForgeApiConfig {
  baseUrl: string;
  timeoutMs: number;
  tokenPath: string;
}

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
  async getTicket(key: string, requestId: string, signal?: AbortSignal): Promise<TicketLookup> {
    const log = { ticket: key, requestId };

    // These keys collapse to `GET /v1/tickets/` (the list route) or `/v1/` and would look found.
    if (key === '' || key === '.' || key === '..') return 'invalid';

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
      response = await this.http.get(`/v1/tickets/${encodeURIComponent(key)}`, {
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
    const code: string | undefined = errorCode(data);

    if (status >= 200 && status < 300 && typeof data === 'object' && data !== null) return 'found';

    if (status === 404 && code !== undefined) return 'not_found';

    // A 4xx (401, 403, 400) will not fix itself: log it louder than a 5xx.
    const level = status >= 500 ? 'warn' : 'error';

    logger[level]({ ...log, status, code }, 'forge-api ticket lookup failed');

    return 'unavailable';
  }
}

function errorCode(body: unknown): string | undefined {
  if (typeof body !== 'object' || body === null) return undefined;

  const { code } = body as { code?: unknown };

  return typeof code === 'string' ? code : undefined;
}
