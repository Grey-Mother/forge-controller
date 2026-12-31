import { StationParseFailure, StationParseResult, StationRequested } from './station.message';
import { RunPollerOptions, StationConsumer, StationConsumerRole } from './runner.types';
import { flowFailuresCounter, messagesMalformedCounter } from './runner.metrics';
import { ControllerRuns } from '../integrations/forge-api/forge-api.types';
import { GATEWAY_ROLE, PLAN_ROLE, StationFlow } from './station.consumer';
import { WorkerFailure, WorkerRun } from './runner.types';
import { parseStationRequest } from './station.message';
import { RunPolling } from '../helpers/constants';
import { isString } from '../helpers/guards';
import { logger } from '../helpers/logger';
import { defaultSleep } from './sleep';
import { randomUUID } from 'crypto';

function runIdOf({ run_id: runId }: StationRequested): string {
  const id: string = runId.toLowerCase();

  return id;
}

function entryRunId(entry: unknown): string | undefined {
  const { run_id: runId }: { run_id?: unknown } = Object(entry);
  const id: string | undefined = isString(runId) ? runId : undefined;

  return id;
}

// NOTE: one run at a time, as a Kafka consumer takes one message at a time.
class RunLane {
  private current: string | undefined;
  private work: Promise<void> = Promise.resolve();
  // NOTE: least recent failure first, so a run that keeps failing does not hold up the others.
  private failed: string[] = [];

  constructor(
    private readonly role: StationConsumerRole,
    private readonly flow: StationFlow,
    private readonly signal: AbortSignal,
  ) {}

  get runId(): string | undefined {
    return this.current;
  }

  startNext(requests: StationRequested[], known: ReadonlySet<string>): void {
    if (this.current) return;

    const own: StationRequested[] = requests.filter(this.role.takes);
    const ownIds: string[] = own.map(runIdOf);

    this.failed = this.failed.filter((id) => ownIds.includes(id));

    const waiting: StationRequested[] = own.filter((request) => {
      const runId: string = runIdOf(request);
      const isNew: boolean = !known.has(runId);

      return isNew;
    });

    const [next]: StationRequested[] = waiting.toSorted((a, b) => this.turn(a) - this.turn(b));

    if (!next) return;

    this.current = runIdOf(next);
    this.work = this.start(next);
  }

  async idle(): Promise<void> {
    await this.work;
  }

  // NOTE: -1 for a run that never failed, so those go first, in forge's order.
  private turn(request: StationRequested): number {
    const id: string = runIdOf(request);
    const turn: number = this.failed.indexOf(id);

    return turn;
  }

  private async start(request: StationRequested): Promise<void> {
    const { ticket_key: ticket, station, attempt }: StationRequested = request;
    const runId: string = runIdOf(request);
    const requestId: string = randomUUID();
    const log: object = { runId, ticket, station, attempt, requestId };

    this.failed = this.failed.filter((id) => id !== runId);

    try {
      await this.flow(request, { requestId, signal: this.signal });
    } catch (err) {
      if (this.signal.aborted) {
        logger.info({ ...log, err }, 'Flow stopped before it finished; forge still has the run');

        return;
      }

      this.failed.push(runId);
      flowFailuresCounter.inc();
      logger.error({ ...log, err }, 'Flow failed; a later poll tries the run again');
    } finally {
      this.current = undefined;
    }
  }
}

// NOTE: takes the place of the Kafka consumers: forge lists the runs that wait and those that ended.
export class RunPoller implements StationConsumer {
  readonly shutdownPriority: number = RunPolling.SHUTDOWN_PRIORITY;
  private readonly stopping: AbortController = new AbortController();
  private readonly lanes: RunLane[];
  private polling: Promise<void> = Promise.resolve();
  // NOTE: ended runs already removed; a finished Kubernetes Job stays listed until its TTL.
  private closed: ReadonlySet<string> = new Set();
  // NOTE: what was logged already, so a problem that stays is not logged every round.
  private malformed: ReadonlySet<string> = new Set();
  private unreported: ReadonlySet<string> = new Set();

  constructor(private readonly options: RunPollerOptions) {
    const roles: StationConsumerRole[] = [GATEWAY_ROLE, PLAN_ROLE];

    this.lanes = roles.map((role) => new RunLane(role, options.flow, this.stopping.signal));
  }

  // NOTE: resolves once polling has started, as a Kafka consumer's run() does.
  async run(): Promise<void> {
    logger.info({ intervalMs: this.options.intervalMs }, 'Polling forge for runs');
    this.polling = this.poll();
  }

  async close(): Promise<void> {
    const reason: Error = new Error('controller is shutting down');

    this.stopping.abort(reason);
    this.options.workers.stopStarts?.();
    await this.polling;

    for (const lane of this.lanes) await lane.idle();
  }

  private async poll(): Promise<void> {
    const { signal }: AbortController = this.stopping;

    while (!signal.aborted) {
      try {
        await this.round(signal);
      } catch (err) {
        if (!signal.aborted) logger.error({ err }, 'Poll failed; trying again');
      }

      await this.pause(signal);
    }
  }

  private async pause(signal: AbortSignal): Promise<void> {
    const { intervalMs, sleepFn = defaultSleep }: RunPollerOptions = this.options;

    try {
      await sleepFn(intervalMs, signal);
    } catch (err) {
      if (!signal.aborted) throw err;
    }
  }

  // NOTE: lanes are read before the list, so a run that finishes starting in between is known.
  private async round(signal: AbortSignal): Promise<void> {
    const { workers, forgeApi, token }: RunPollerOptions = this.options;
    const requestId: string = randomUUID();
    const inProgress: string[] = this.lanes.flatMap(({ runId }) => runId ?? []);
    const listed: WorkerRun[] = await workers.listRuns();
    const listedIds: string[] = listed.map(({ runId }) => runId);
    const sent: WorkerRun[] = this.toSend(listed);
    const sentIds: string[] = sent.map(({ runId }) => runId);
    const answer: ControllerRuns = await forgeApi.getControllerRuns(
      sentIds,
      token,
      requestId,
      signal,
    );

    const endedIds: string[] = answer.ended.map((id) => id.toLowerCase());
    const ended: Set<string> = new Set(endedIds);
    const known: Set<string> = new Set([...inProgress, ...listedIds]);
    const requests: StationRequested[] = this.parse(answer.requested);

    await this.removeEnded(sent, ended);
    await this.reportDead(sent, ended, requestId, signal);
    signal.throwIfAborted();

    for (const lane of this.lanes) lane.startNext(requests, known);
  }

  // NOTE: a closed run that runs again was started as it ended, so it is sent, and removed, again.
  private toSend(listed: WorkerRun[]): WorkerRun[] {
    const listedIds: string[] = listed.map(({ runId }) => runId);
    const closedIds: string[] = listedIds.filter((id) => this.closed.has(id));

    this.closed = new Set(closedIds);

    const open: WorkerRun[] = listed.filter(
      ({ runId, running }) => running || !this.closed.has(runId),
    );

    const ordered: WorkerRun[] = open.toSorted((a, b) => Number(b.running) - Number(a.running));
    const sent: WorkerRun[] = ordered.slice(0, RunPolling.MAX_SENT_RUNS);

    return sent;
  }

  private async removeEnded(sent: WorkerRun[], ended: ReadonlySet<string>): Promise<void> {
    const runs: WorkerRun[] = sent.filter(({ runId }) => ended.has(runId));

    for (const { runId } of runs) {
      try {
        const removed: string[] = await this.options.workers.deleteRunning(runId);

        this.closed = new Set([...this.closed, runId]);
        logger.info({ runId, removed }, 'Run has ended in forge; its worker is removed');
      } catch (err) {
        logger.error({ runId, err }, 'Could not remove an ended run; the next poll tries again');
      }
    }
  }

  // NOTE: an agent reports before it exits, so a finished run forge still has open never reported.
  private async reportDead(
    sent: WorkerRun[],
    ended: ReadonlySet<string>,
    requestId: string,
    signal: AbortSignal,
  ): Promise<void> {
    const unreported: Set<string> = new Set();

    for (const { runId, failure } of sent) {
      if (!failure || ended.has(runId)) continue;

      const reported: boolean = await this.report(runId, failure, requestId, signal);

      if (!reported) unreported.add(runId);
    }

    this.unreported = unreported;
  }

  private async report(
    runId: string,
    { ticketId, reason }: WorkerFailure,
    requestId: string,
    signal: AbortSignal,
  ): Promise<boolean> {
    const log: object = { runId, ticketId, reason, requestId };

    try {
      await this.options.forgeApi.reportRunFailed({ ticketId, runId, reason }, requestId, signal);
      logger.warn(log, 'Run ended without a report; reported it to forge as failed');

      return true;
    } catch (err) {
      signal.throwIfAborted();

      if (!this.unreported.has(runId))
        logger.error({ ...log, err }, 'Could not report a dead run; every poll tries again');

      return false;
    }
  }

  private parse(entries: unknown[]): StationRequested[] {
    const requests: StationRequested[] = [];
    const malformed: Set<string> = new Set();

    for (const entry of entries) {
      const parsed: StationParseResult = parseStationRequest(entry);

      if (parsed.success) {
        requests.push(parsed.data);
        continue;
      }

      const key: string = entryRunId(entry) ?? JSON.stringify(entry);

      if (!this.malformed.has(key) && !malformed.has(key)) this.logMalformed(entry, parsed);

      malformed.add(key);
    }

    this.malformed = malformed;

    return requests;
  }

  private logMalformed(entry: unknown, { reason, detail }: StationParseFailure): void {
    const runId: string | undefined = entryRunId(entry);

    messagesMalformedCounter.inc({ reason });
    logger.error({ runId, reason, detail }, 'Malformed run in the answer of forge; skipping it');
  }
}
