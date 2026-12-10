import axios, { AxiosInstance, AxiosResponse } from 'axios';
import { Headers } from '../../helpers/constants';
import { logger } from '../../helpers/logger';

/**
 * forge-api is greymother-api. From its OpenAPI spec (Grey-Mother/forge `src/docs/swagger.yaml`):
 * - `GET /v1/tickets/{id}` (`getTicketById`) reads one ticket by its UUID. Only whether it exists
 *   matters here. `X-Request-Id` is required.
 * - Errors are `{ description }`. A missing ticket is a 404 with the description
 *   `Ticket '<id>' does not exist`; a malformed id is a 400 from the request validator.
 * - The route needs no auth, so no `Authorization` header is sent.
 *
 * Only that exact 404 counts as "not found", and only a 2xx whose body is that ticket (same `id`)
 * as "found". forge-api answers an unknown route (e.g. a base URL with a wrong path prefix) with a
 * 404 of the same shape, and an ingress or another service with its own answer: either would
 * otherwise drop or pass every message. Everything else is "unavailable": the design keeps the
 * message for every failure except a missing ticket.
 * An id that is not a UUID is "invalid", without asking forge-api (it would only answer 400).
 */
export type TicketLookup = 'found' | 'not_found' | 'invalid' | 'unavailable';

export interface ForgeApiConfig {
  baseUrl: string;
  timeoutMs: number;
}

// The `format: uuid` check forge-api's request validator applies to the path id.
const UUID = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i;

export class ForgeApiClient {
  private readonly http: AxiosInstance;

  // Plain axios rather than helpers/http: that one logs whole response bodies at info.
  constructor(private readonly config: ForgeApiConfig) {
    this.http = axios.create({ baseURL: config.baseUrl, validateStatus: () => true });
  }

  /**
   * `signal` cancels a lookup in flight (shutdown, rebalance): the call then rejects with the
   * signal's reason instead of answering.
   */
  async getTicket(id: string, requestId: string, signal?: AbortSignal): Promise<TicketLookup> {
    const log = { ticketId: id, requestId };

    if (!UUID.test(id)) return 'invalid';

    // A hard deadline for the whole request; axios's own timeout only watches the socket.
    const deadline: AbortSignal = AbortSignal.timeout(this.config.timeoutMs);
    let response: AxiosResponse;

    try {
      response = await this.http.get(`/v1/tickets/${id}`, {
        headers: { [Headers.X_REQUEST_ID]: requestId },
        signal: signal ? AbortSignal.any([deadline, signal]) : deadline,
      });
    } catch (err) {
      signal?.throwIfAborted();

      // Timeout, connection refused, DNS: no answer. Only its code and message are logged, not the
      // whole AxiosError. A deadline hit surfaces as axios's ERR_CANCELED.
      const { code, message } = deadline.aborted
        ? { code: 'ETIMEDOUT', message: `no answer within ${this.config.timeoutMs}ms` }
        : (err as { code?: string; message?: string });

      logger.warn({ ...log, code, message }, 'forge-api did not answer the ticket lookup');

      return 'unavailable';
    }

    const { status, data } = response;
    const description: string | undefined = errorDescription(data);

    // Found only when the body is the ticket asked for: a 2xx from anything else (a wrong base URL
    // answering `200 {}`) would otherwise pass every message.
    if (status >= 200 && status < 300 && ticketId(data)?.toLowerCase() === id.toLowerCase())
      return 'found';

    if (status === 404 && description === `Ticket '${id}' does not exist`) return 'not_found';

    // A 4xx (400, an unknown-route 404) will not fix itself: log it louder than a 5xx.
    const level = status >= 500 ? 'warn' : 'error';

    logger[level]({ ...log, status, description }, 'forge-api ticket lookup failed');

    return 'unavailable';
  }
}

// The `id` of forge-api's Ticket body, if it has one.
function ticketId(body: unknown): string | undefined {
  if (typeof body !== 'object' || body === null) return undefined;

  const { id } = body as { id?: unknown };

  return typeof id === 'string' ? id : undefined;
}

// forge-api's ErrorResponse: `{ description: string }`.
function errorDescription(body: unknown): string | undefined {
  if (typeof body !== 'object' || body === null) return undefined;

  const { description } = body as { description?: unknown };

  return typeof description === 'string' ? description : undefined;
}
