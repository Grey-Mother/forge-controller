import axios, { AxiosInstance, AxiosResponse, isAxiosError } from 'axios';
import { Lookup, NoAnswer } from './forge-api.types';
import { Headers } from '../../helpers/constants';
import { logger } from '../../helpers/logger';

/**
 * forge-api is greymother-api. From its OpenAPI spec (Grey-Mother/forge `src/docs/swagger.yaml`):
 * - `GET /v1/tickets/{id}` (`getTicketById`) reads one ticket by its UUID. `X-Request-Id` is
 *   required.
 * - Errors are `{ description }`. A missing ticket is a 404 with the description
 *   `Ticket '<id>' does not exist`; a malformed id is a 400 from the request validator.
 * - The route needs no auth, so no `Authorization` header is sent. It does need `X-User-Id`;
 *   the controller is no user, so it sends the wildcard `*`.
 */

/** forge-api's `Ticket`: the fields the controller reads. The body carries more; they are kept. */
export interface Ticket {
  id: string;
  key: string;
  title: string;
  status: string;
  repositories: string[];
  [field: string]: unknown;
}

/** The id is not a UUID, so it cannot name a ticket. forge-api was not asked. */
export class InvalidTicketIdError extends Error {
  override readonly name = 'InvalidTicketIdError';

  constructor(readonly ticketId: string) {
    super('Ticket id is not a UUID');
  }
}

/** forge-api gave no usable answer: no answer at all, or one that is neither the ticket nor its 404. */
export class ForgeApiError extends Error {
  override readonly name = 'ForgeApiError';

  constructor(
    message: string,
    readonly details: { status?: number; code?: string; description?: string } = {},
  ) {
    super(message);
  }
}

export interface ForgeApiConfig {
  baseUrl: string;
  timeoutMs: number;
}

// The `X-User-Id` the controller sends: it acts for no one user.
const ANY_USER = '*';

// The `format: uuid` check forge-api's request validator applies to the path id.
const UUID = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i;

export class ForgeApiClient {
  private readonly http: AxiosInstance;

  // Plain axios rather than helpers/http: that one logs whole response bodies at info.
  constructor(private readonly config: ForgeApiConfig) {
    this.http = axios.create({ baseURL: config.baseUrl, validateStatus: () => true });
  }

  /**
   * Reads the ticket `id`.
   *
   * - Resolves the ticket when forge-api answers 2xx with a body whose `id` is `id`.
   * - Resolves `undefined` when forge-api answers its own 404, `Ticket '<id>' does not exist`.
   * - Rejects with `InvalidTicketIdError`, without calling forge-api, when `id` is not a UUID.
   * - Rejects with `ForgeApiError` (logged) for everything else: a timeout, a connection error, a
   *   5xx, any other 4xx, any other 404 (forge-api's unknown-route 404 at a wrong base URL, an
   *   ingress page) and any other 2xx (a wrong service answering `200 {}`). Those must not drop or
   *   pass a message.
   * - `signal` cancels a lookup in flight (shutdown, rebalance): the call rejects with its reason.
   */
  async getTicket(
    id: string,
    requestId: string,
    signal?: AbortSignal,
  ): Promise<Ticket | undefined> {
    const log = { ticketId: id, requestId };

    if (!UUID.test(id)) throw new InvalidTicketIdError(id);

    const headers: Record<string, string> = {
      [Headers.X_REQUEST_ID]: requestId,
      [Headers.X_USER_ID]: ANY_USER,
    };

    const path: string = `/v1/tickets/${id}`;
    const response: AxiosResponse = await this.send(path, headers, 'ticket', log, signal);
    const { status, data } = response;

    if (status >= 200 && status < 300 && ticketId(data)?.toLowerCase() === id.toLowerCase())
      return data as Ticket;

    const description: string | undefined = errorDescription(data);

    if (status === 404 && description === `Ticket '${id}' does not exist`) return undefined;

    // A 4xx (400, an unknown-route 404) or an unexpected 2xx will not fix itself: log it louder
    // than a 5xx.
    const level = status >= 500 ? 'warn' : 'error';

    logger[level]({ ...log, status, description }, 'forge-api ticket lookup failed');

    throw new ForgeApiError('forge-api ticket lookup failed', { status, description });
  }

  // NOTE: no answer (timeout, connection refused, DNS) is logged and thrown as a ForgeApiError.
  private async send(
    path: string,
    headers: Record<string, string>,
    lookup: Lookup,
    log: object,
    signal?: AbortSignal,
  ): Promise<AxiosResponse> {
    // NOTE: a hard deadline for the whole request; axios's own timeout only watches the socket.
    const deadline: AbortSignal = AbortSignal.timeout(this.config.timeoutMs);
    const linked: AbortSignal = signal ? AbortSignal.any([deadline, signal]) : deadline;

    try {
      const response: AxiosResponse = await this.http.get(path, { headers, signal: linked });

      return response;
    } catch (err) {
      signal?.throwIfAborted();

      const { code, message }: NoAnswer = noAnswer(err, deadline, this.config.timeoutMs);

      logger.warn({ ...log, code, message }, `forge-api did not answer the ${lookup} lookup`);

      throw new ForgeApiError(`forge-api did not answer the ${lookup} lookup`, { code });
    }
  }
}

// NOTE: only the code and message are logged, never the AxiosError with its request config.
function noAnswer(err: unknown, deadline: AbortSignal, timeoutMs: number): NoAnswer {
  const timeout: NoAnswer = { code: 'ETIMEDOUT', message: `no answer within ${timeoutMs}ms` };
  const failure: NoAnswer = isAxiosError(err) ? { code: err.code, message: err.message } : {};
  const answer: NoAnswer = deadline.aborted ? timeout : failure;

  return answer;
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
