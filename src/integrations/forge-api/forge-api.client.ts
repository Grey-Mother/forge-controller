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
 * Only a 404 that carries that error body counts as "not found". A 404 without it comes from
 * something in front of forge-api (a wrong base URL, an ingress with no route), and treating it as
 * "not found" would drop every message. Everything else that is not 2xx is "unavailable": the
 * design keeps the message for every failure except a missing ticket.
 */
export type TicketLookup = 'found' | 'not_found' | 'unavailable';

export interface ForgeApiConfig {
  baseUrl: string;
  timeoutMs: number;
  tokenPath: string;
}

type ReadToken = (path: string) => Promise<string>;

const readTokenFile: ReadToken = async (path) => (await readFile(path, 'utf8')).trim();

export class ForgeApiClient {
  private readonly http: AxiosInstance;

  // Plain axios rather than helpers/http: that one logs request headers (the bearer token) and
  // whole response bodies at info.
  constructor(
    private readonly config: ForgeApiConfig,
    private readonly readToken: ReadToken = readTokenFile,
  ) {
    this.http = axios.create({
      baseURL: config.baseUrl,
      timeout: config.timeoutMs,
      responseType: 'json',
      validateStatus: () => true,
    });
  }

  async getTicket(key: string, requestId: string): Promise<TicketLookup> {
    const log = { ticket: key, requestId };
    let token: string;

    try {
      token = await this.readToken(this.config.tokenPath);
    } catch (err) {
      logger.error({ err, ...log, tokenPath: this.config.tokenPath }, 'forge-api token unreadable');

      return 'unavailable';
    }

    let response: AxiosResponse;

    try {
      response = await this.http.get(`/v1/tickets/${encodeURIComponent(key)}`, {
        headers: { Authorization: `Bearer ${token}`, [Headers.X_REQUEST_ID]: requestId },
      });
    } catch (err) {
      // Timeout, connection refused, DNS: no answer from forge-api.
      logger.warn({ err, ...log }, 'forge-api did not answer the ticket lookup');

      return 'unavailable';
    }

    const { status } = response;

    if (status >= 200 && status < 300) return 'found';

    if (status === 404 && errorCode(response.data) !== undefined) return 'not_found';

    // A 4xx other than a forge-api 404 (401, 403, 400) will not fix itself: log it louder.
    const level = status >= 500 ? 'warn' : 'error';

    logger[level](
      { ...log, status, code: errorCode(response.data) },
      'forge-api ticket lookup failed',
    );

    return 'unavailable';
  }
}

function errorCode(body: unknown): string | undefined {
  if (typeof body !== 'object' || body === null) return undefined;

  const { code } = body as { code?: unknown };

  return typeof code === 'string' ? code : undefined;
}
