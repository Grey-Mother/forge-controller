import { ControllerRuns, FailedRunReport, RunReportBody } from './forge-api.types';
import { Budget, FailureLevel, Lookup, NoAnswer } from './forge-api.types';
import axios, { AxiosInstance, AxiosResponse, isAxiosError } from 'axios';
import { AxiosRequestConfig } from 'axios';
import { ForgeApi, Headers } from '../../helpers/constants';
import { StatusCodes } from 'http-status-codes';
import { logger } from '../../helpers/logger';
import { Run } from './forge-api.types';

/**
 * The client of the forge API. From its OpenAPI spec (Grey-Mother/forge `src/docs/swagger.yaml`):
 * - `GET /v1/tickets/{id}` (`getTicketById`) reads one ticket by its UUID. `X-Request-Id` is
 *   required.
 * - Errors are `{ description }`. A missing ticket is a 404 with the description
 *   `Ticket '<id>' does not exist`; a malformed id is a 400 from the request validator.
 * - The route needs no auth, so no `Authorization` header is sent. It does need `X-User-Id`;
 *   the controller is no user, so it sends the wildcard `*`.
 * - The ticket carries `runs`, every run of the ticket with its `id` and `status`; `getRun` reads a
 *   run from there.
 * - `GET /v1/budget` (`getBudget`, GM-035) reads the month's budget. It takes `X-Request-Id` only,
 *   no `X-User-Id` and no auth; `allowed` says whether more runs may start.
 * - `GET /v1/controller/runs` (polling) lists the runs that wait and which of `running` have ended.
 *   It takes the controller's token as a bearer token.
 * - `PATCH /v1/tickets/{id}/runs/{run_id}` (`reportRun`) takes `X-Request-Id` only. A report on a
 *   run that already ended answers 200 and changes nothing.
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

/** forge-api gave no usable answer: no answer at all, or one that is not what was asked for. */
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

const NO_RUNS: string =
  'forge-api ticket lists no runs; the run check needs a forge-api whose tickets carry `runs`';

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

    if (isSuccess(status) && ticketId(data)?.toLowerCase() === id.toLowerCase())
      return data as Ticket;

    const description: string | undefined = errorDescription(data);

    if (status === 404 && description === `Ticket '${id}' does not exist`) return undefined;

    const level: FailureLevel = failureLevel(status);

    logger[level]({ ...log, status, description }, 'forge-api ticket lookup failed');

    throw new ForgeApiError('forge-api ticket lookup failed', { status, description });
  }

  // NOTE: reads the ticket, since the run's own route needs a user session and answers us 401.
  async getRun(
    ticketId: string,
    runId: string,
    requestId: string,
    signal?: AbortSignal,
  ): Promise<Run | undefined> {
    const ticket: Ticket | undefined = await this.getTicket(ticketId, requestId, signal);

    if (!ticket) return undefined;

    const { runs }: Ticket = ticket;
    const id: string = runId.toLowerCase();
    const matches: (value: unknown) => boolean = hasId(id);

    // NOTE: named apart, since an older forge-api lists no `runs` and every request then waits.
    if (!Array.isArray(runs)) {
      logger.error({ ticketId, runId, requestId }, NO_RUNS);

      throw new ForgeApiError(NO_RUNS);
    }

    const found: unknown = runs.find(matches);

    // NOTE: only this run is validated, so a bad entry of another run cannot hold the request.
    if (found === undefined) return undefined;

    // NOTE: thrown, so a bad answer is asked again and never read as a missing run.
    if (!isRun(found)) {
      logger.error({ ticketId, runId, requestId }, 'forge-api ticket has no valid runs');

      throw new ForgeApiError('forge-api ticket has no valid runs');
    }

    return found;
  }

  async getBudget(requestId: string, signal?: AbortSignal): Promise<Budget> {
    const log: object = { requestId };
    const headers: Record<string, string> = { [Headers.X_REQUEST_ID]: requestId };
    const response: AxiosResponse = await this.send(
      ForgeApi.BUDGET_PATH,
      headers,
      'budget',
      log,
      signal,
    );

    const { status, data }: AxiosResponse<unknown> = response;

    if (isSuccess(status) && isBudget(data)) {
      const budget: Budget = { allowed: data.allowed };

      return budget;
    }

    const description: string | undefined = errorDescription(data);
    const level: FailureLevel = failureLevel(status);

    logger[level]({ ...log, status, description }, 'forge-api budget lookup failed');

    throw new ForgeApiError('forge-api budget lookup failed', { status, description });
  }

  // NOTE: the token and the body are secrets, so neither is ever logged or put in an error.
  async getControllerRuns(
    runIds: string[],
    token: string,
    requestId: string,
    signal?: AbortSignal,
  ): Promise<ControllerRuns> {
    const log: object = { requestId };
    const query: string = runIds.length ? `?running=${runIds.join(',')}` : '';
    const path: string = `${ForgeApi.CONTROLLER_RUNS_PATH}${query}`;
    const headers: Record<string, string> = {
      [Headers.X_REQUEST_ID]: requestId,
      [Headers.AUTHORIZATION]: `Bearer ${token}`,
    };

    const response: AxiosResponse = await this.send(path, headers, 'controller runs', log, signal);
    const { status, data }: AxiosResponse<unknown> = response;

    if (isSuccess(status) && isControllerRuns(data)) {
      const runs: ControllerRuns = { requested: data.requested, ended: data.ended };

      return runs;
    }

    const description: string | undefined = errorDescription(data);
    const level: FailureLevel = failureLevel(status);

    logger[level]({ ...log, status, description }, 'forge-api controller runs lookup failed');

    throw new ForgeApiError('forge-api controller runs lookup failed', { status, description });
  }

  // NOTE: any 2xx is success, since forge-api answers 200 when the run had already ended.
  async reportRunFailed(
    { ticketId, runId, reason }: FailedRunReport,
    requestId: string,
    signal?: AbortSignal,
  ): Promise<void> {
    const log: object = { ticketId, runId, requestId };
    const path: string = `/v1/tickets/${ticketId}/runs/${runId}`;
    const headers: Record<string, string> = { [Headers.X_REQUEST_ID]: requestId };
    const body: RunReportBody = { status: 'failed', error: reason };
    const response: AxiosResponse = await this.send(path, headers, 'run report', log, signal, body);
    const { status, data }: AxiosResponse<unknown> = response;

    if (isSuccess(status)) return;

    const description: string | undefined = errorDescription(data);
    const level: FailureLevel = failureLevel(status);

    logger[level]({ ...log, status, description }, 'forge-api run report failed');

    throw new ForgeApiError('forge-api run report failed', { status, description });
  }

  // NOTE: a GET, or a PATCH when there is a body. No answer (timeout, connection refused, DNS) is
  // logged and thrown as a ForgeApiError.
  private async send(
    path: string,
    headers: Record<string, string>,
    lookup: Lookup,
    log: object,
    signal?: AbortSignal,
    body?: RunReportBody,
  ): Promise<AxiosResponse> {
    // NOTE: a hard deadline for the whole request; axios's own timeout only watches the socket.
    const deadline: AbortSignal = AbortSignal.timeout(this.config.timeoutMs);
    const linked: AbortSignal = signal ? AbortSignal.any([deadline, signal]) : deadline;
    const config: AxiosRequestConfig = { headers, signal: linked };

    try {
      const response: AxiosResponse = body
        ? await this.http.patch(path, body, config)
        : await this.http.get(path, config);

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
  const failure: NoAnswer = failureOf(err);
  const answer: NoAnswer = deadline.aborted ? timeout : failure;

  return answer;
}

// NOTE: an error that is not from axios still keeps its message, so the reason is not lost.
function failureOf(err: unknown): NoAnswer {
  if (isAxiosError(err)) {
    const axiosFailure: NoAnswer = { code: err.code, message: err.message };

    return axiosFailure;
  }

  const failure: NoAnswer = err instanceof Error ? { message: err.message } : {};

  return failure;
}

// NOTE: a 4xx or an unexpected 2xx will not fix itself, so it is logged louder than a 5xx.
function failureLevel(status: number): FailureLevel {
  const level: FailureLevel = isServerError(status) ? 'warn' : 'error';

  return level;
}

// The `id` of forge-api's Ticket body, if it has one.
function ticketId(body: unknown): string | undefined {
  if (!isObject(body) || !('id' in body)) return undefined;

  const id: string | undefined = isString(body.id) ? body.id : undefined;

  return id;
}

// forge-api's ErrorResponse: `{ description: string }`.
function errorDescription(body: unknown): string | undefined {
  if (!isObject(body) || !('description' in body)) return undefined;

  const description: string | undefined = isString(body.description) ? body.description : undefined;

  return description;
}

function isSuccess(status: number): boolean {
  const success: boolean = status >= StatusCodes.OK && status < StatusCodes.MULTIPLE_CHOICES;

  return success;
}

function isServerError(status: number): boolean {
  const serverError: boolean = status >= StatusCodes.INTERNAL_SERVER_ERROR;

  return serverError;
}

function isBoolean(value: unknown): value is boolean {
  const boolean: boolean = typeof value === 'boolean';

  return boolean;
}

// NOTE: only allowed is read; the limits are left out when unset.
function isBudget(body: unknown): body is Budget {
  const budget: boolean = isObject(body) && 'allowed' in body && isBoolean(body.allowed);

  return budget;
}

function isControllerRuns(body: unknown): body is ControllerRuns {
  const runs: boolean =
    isObject(body) &&
    'requested' in body &&
    'ended' in body &&
    Array.isArray(body.requested) &&
    Array.isArray(body.ended) &&
    body.ended.every(isString);

  return runs;
}

function isRun(value: unknown): value is Run {
  const run: boolean =
    isObject(value) &&
    'id' in value &&
    'status' in value &&
    isString(value.id) &&
    isString(value.status);

  return run;
}

// NOTE: an entry without a string id matches no run.
function hasId(id: string): (value: unknown) => boolean {
  return (value: unknown): boolean => {
    const matched: boolean =
      isObject(value) && 'id' in value && isString(value.id) && value.id.toLowerCase() === id;

    return matched;
  };
}

function isString(value: unknown): value is string {
  const string: boolean = typeof value === 'string';

  return string;
}

function isObject(value: unknown): value is object {
  const object: boolean = typeof value === 'object' && value !== null;

  return object;
}
