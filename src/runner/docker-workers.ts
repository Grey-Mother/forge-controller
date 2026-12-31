import { failureOf, groupRuns, isActive, isRunning, lastContainer, phaseOf } from './docker-phase';
import { DockerRunState, DockerSettings, RunFiles, RunPhase, RunSpec } from './runner.types';
import { ContainerSpec, StationConsumer, StationJobResult, WorkerRun } from './runner.types';
import { DockerContainer, DockerVolume, Labels } from '../integrations/docker/docker.types';
import { DockerClient } from '../integrations/docker/docker.client';
import { readRunFiles, verifyFiles } from './docker-files';
import { olderJobsDeletedCounter } from './runner.metrics';
import { StationRequested } from './station.message';
import { DockerEnv } from '../helpers/env.docker';
import { DockerRun } from '../helpers/constants';
import { defaultSleep, Sleep } from './sleep';
import { buildRunSpec } from './docker-spec';
import { RunRequest } from './runner.types';
import { logger } from '../helpers/logger';

const { LABELS }: typeof DockerRun = DockerRun;

// NOTE: a finished run keeps its containers until forge ends it, which stops a second start.
export class DockerWorkers implements StationConsumer {
  readonly shutdownPriority: number = DockerRun.SHUTDOWN_PRIORITY;
  private readonly stopping: AbortController = new AbortController();
  private watching: Promise<void> = Promise.resolve();
  private lock: Promise<void> = Promise.resolve();
  // NOTE: what was logged already, so a run that stays as it is, is not logged every round.
  private finished: Set<string> = new Set();
  private failing: Set<string> = new Set();

  constructor(
    private readonly client: DockerClient,
    private readonly settings: DockerSettings,
    private readonly sleepFn: Sleep = defaultSleep,
  ) {}

  async verifyAccess(): Promise<void> {
    const { docker }: DockerSettings = this.settings;

    await verifyFiles(docker);
    await this.client.ping();
    await this.client.inspectNetwork(docker.DOCKER_NETWORK);
  }

  async run(): Promise<void> {
    this.watching = this.watch();
  }

  // NOTE: the poller calls it before it waits for its flows, since a pull can take many minutes.
  stopStarts(): void {
    const reason: Error = new Error('controller is shutting down');

    this.stopping.abort(reason);
  }

  // NOTE: agents keep running; the next start finds them in Docker.
  async close(): Promise<void> {
    this.stopStarts();
    await this.watching;
    await this.lock;
  }

  async createForStation(request: StationRequested): Promise<StationJobResult> {
    const files: RunFiles = await readRunFiles(this.settings.docker, request);
    const spec: RunSpec = buildRunSpec(request, this.settings, files);

    await this.pullIfMissing();

    const created: boolean = await this.exclusive(() => this.start(spec));
    const { name }: ContainerSpec = spec.containers.agent;

    return { name, created };
  }

  // NOTE: removes a finished run too, unlike Kubernetes, whose TTL does that.
  async deleteRunning(runId: string): Promise<string[]> {
    const id: string = runId.toLowerCase();
    const removed: string[] = await this.exclusive(() => this.remove(id));

    return removed;
  }

  // NOTE: listed before the lock: a run started while this waits for it may be newer, so it is not removed.
  async clear(run: RunRequest, signal: AbortSignal): Promise<void> {
    signal.throwIfAborted();

    const older: DockerRunState[] = await this.listOlder(run);

    for (const stale of older) await this.exclusive(() => this.removeOlder(stale, run, signal));

    // NOTE: an abort that lands during a removal must not let the new run start.
    signal.throwIfAborted();
  }

  async countRunning(): Promise<number> {
    const runs: WorkerRun[] = await this.listRuns();
    const count: number = runningCount(runs);

    return count;
  }

  async listRuns(): Promise<WorkerRun[]> {
    const { deadlineSeconds }: DockerSettings = this.settings;
    const states: DockerRunState[] = await this.loadRuns();
    const runs: WorkerRun[] = states.map((run) => {
      const phase: RunPhase = this.phase(run);
      const running: boolean = isRunning(phase);
      const { runId }: DockerRunState = run;

      return {
        runId,
        running,
        ...(isFinished(phase) && { failure: failureOf(run, deadlineSeconds) }),
      };
    });

    return runs;
  }

  // NOTE: one change at a time, so neither a start, a removal nor the watch sees half of another.
  private async exclusive<T>(work: () => Promise<T>): Promise<T> {
    const { promise, resolve }: PromiseWithResolvers<void> = Promise.withResolvers<void>();
    const previous: Promise<void> = this.lock;

    this.lock = promise;
    await previous;

    try {
      const result: T = await work();

      return result;
    } finally {
      resolve();
    }
  }

  private ownLabels(): Labels {
    const labels: Labels = { [LABELS.OWNER]: this.settings.docker.DOCKER_PREFIX };

    return labels;
  }

  private async loadRuns(): Promise<DockerRunState[]> {
    const labels: Labels = this.ownLabels();
    const containers: DockerContainer[] = await this.client.listContainers(labels);
    const runs: DockerRunState[] = groupRuns(containers);

    return runs;
  }

  private async listOlder({ ticketId, runId }: RunRequest): Promise<DockerRunState[]> {
    const id: string = runId.toLowerCase();
    const labels: Labels = { ...this.ownLabels(), [LABELS.TICKET_ID]: ticketId.toLowerCase() };
    const containers: DockerContainer[] = await this.client.listContainers(labels);
    const runs: DockerRunState[] = groupRuns(containers);
    const older: DockerRunState[] = runs.filter((run) => run.runId !== id);

    return older;
  }

  private async removeOlder(
    stale: DockerRunState,
    { ticketId, runId: newRunId, requestId }: RunRequest,
    signal: AbortSignal,
  ): Promise<void> {
    signal.throwIfAborted();

    const { runId: oldRunId }: DockerRunState = stale;
    const phase: RunPhase = this.phase(stale);
    const removed: string[] = await this.remove(oldRunId);

    // NOTE: another lane or the poller removed it while this waited for the lock.
    if (!removed.length) return;

    if (isRunning(phase)) olderJobsDeletedCounter.inc();

    logger.info(
      { removed, ticketId, oldRunId, newRunId, requestId },
      'Removed an older run of the ticket',
    );
  }

  private phase(run: DockerRunState): RunPhase {
    const now: number = Date.now();
    const phase: RunPhase = phaseOf(run, this.settings.deadlineSeconds, now);

    return phase;
  }

  private async pullIfMissing(): Promise<void> {
    const { AGENT_IMAGE: image }: DockerEnv = this.settings.docker;
    const present: boolean = await this.client.hasImage(image);

    if (present) return;

    logger.info({ image }, 'Pulling the agent image');
    await this.client.pullImage(image, this.stopping.signal);
  }

  private async start(spec: RunSpec): Promise<boolean> {
    // NOTE: a shutdown may have begun during the pull or the wait for the lock.
    this.stopping.signal.throwIfAborted();

    const runs: WorkerRun[] = await this.listRuns();

    if (runs.some(({ runId }) => runId === spec.runId)) return false;

    this.assertRoom(runs);

    try {
      await this.createRun(spec);
    } catch (err) {
      await this.removeFailedStart(spec.runId);

      throw err;
    }

    return true;
  }

  // NOTE: counted again under the lock: both lanes may have seen the same free slot.
  private assertRoom(runs: WorkerRun[]): void {
    const count: number = runningCount(runs);
    const { maxWorkers }: DockerSettings = this.settings;

    if (count >= maxWorkers)
      throw new Error(`No free worker: ${count} of ${maxWorkers} are running`);
  }

  private async createRun({ labels, volumes: names, containers }: RunSpec): Promise<void> {
    const { volumes, prepare, agent }: RunSpec['containers'] = containers;

    for (const name of names) await this.client.createVolume(name, labels);

    await this.client.createContainer(volumes.name, volumes.body);
    await this.client.startContainer(volumes.name);

    const exitCode: number = await this.client.waitContainer(volumes.name);

    if (exitCode) throw new Error(`Could not prepare the volumes: chown exit code ${exitCode}`);

    await this.client.removeContainer(volumes.name);
    // NOTE: the agent first, so a started `prepare` always has its agent.
    await this.client.createContainer(agent.name, agent.body);
    await this.client.createContainer(prepare.name, prepare.body);
    await this.client.startContainer(prepare.name);
  }

  // NOTE: the start's own error is the one to throw; the watch removes what is left here.
  private async removeFailedStart(runId: string): Promise<void> {
    try {
      await this.remove(runId);
    } catch (err) {
      logger.error({ runId, err }, 'Could not remove a failed start; the watch tries again');
    }
  }

  private async remove(runId: string): Promise<string[]> {
    const labels: Labels = { ...this.ownLabels(), [LABELS.RUN_ID]: runId };
    const containers: DockerContainer[] = await this.client.listContainers(labels);
    const names: string[] = containers.map(({ name }) => name);

    await this.stop(containers);

    for (const name of names) await this.client.removeContainer(name);

    const volumes: DockerVolume[] = await this.client.listVolumes(labels);

    for (const { name } of volumes) await this.client.removeVolume(name);

    return names;
  }

  private async stop(containers: DockerContainer[]): Promise<void> {
    const active: DockerContainer[] = containers.filter(isActive);

    for (const { name } of active) await this.client.stopContainer(name);
  }

  private async watch(): Promise<void> {
    const { signal }: AbortController = this.stopping;

    while (!signal.aborted) {
      try {
        await this.exclusive(() => this.watchOnce());
      } catch (err) {
        logger.error({ err }, 'Could not check the Docker runs; trying again');
      }

      await this.pause(signal);
    }
  }

  private async pause(signal: AbortSignal): Promise<void> {
    try {
      await this.sleepFn(DockerRun.WATCH_INTERVAL_MS, signal);
    } catch (err) {
      if (!signal.aborted) throw err;
    }
  }

  private async watchOnce(): Promise<void> {
    const runs: DockerRunState[] = await this.loadRuns();
    const ids: string[] = runs.map(({ runId }) => runId);
    const runIds: Set<string> = new Set(ids);

    this.finished = this.finished.intersection(runIds);
    this.failing = this.failing.intersection(runIds);

    for (const run of runs) await this.tryAdvance(run);

    await this.removeLooseVolumes(runIds);
  }

  private async tryAdvance(run: DockerRunState): Promise<void> {
    const { runId, ticketId }: DockerRunState = run;

    try {
      await this.advance(run);
      this.failing.delete(runId);
    } catch (err) {
      if (!this.failing.has(runId))
        logger.error({ runId, ticketId, err }, 'Could not move a run on; every check tries again');

      this.failing.add(runId);
    }
  }

  private async advance(run: DockerRunState): Promise<void> {
    const { runId, ticketId, containers, agent }: DockerRunState = run;
    const phase: RunPhase = this.phase(run);

    switch (phase) {
      case 'half_made':
        logger.warn({ runId, ticketId }, 'Removing a run that was cut off while it was made');
        await this.remove(runId);
        break;
      case 'ready':
        await this.client.startContainer(agent!.name);
        break;
      case 'overdue':
        logger.warn({ runId, ticketId }, 'Stopping a run that passed its deadline');
        await this.stop(containers);
        break;
      case 'finished':
        this.logFinished(run);
        break;
      case 'active':
        break;
      default:
        phase satisfies never;
    }
  }

  private logFinished(run: DockerRunState): void {
    const { runId, ticketId }: DockerRunState = run;

    if (this.finished.has(runId)) return;

    const { name, exitCode, oomKilled }: DockerContainer = lastContainer(run);

    this.finished.add(runId);
    logger.info({ runId, ticketId, container: name, exitCode, oomKilled }, 'Run finished');
  }

  private async removeLooseVolumes(runIds: ReadonlySet<string>): Promise<void> {
    const labels: Labels = this.ownLabels();
    const volumes: DockerVolume[] = await this.client.listVolumes(labels);
    const loose: DockerVolume[] = volumes.filter(
      ({ labels: own }) => !runIds.has(own[LABELS.RUN_ID]),
    );

    for (const { name } of loose) await this.client.removeVolume(name);
  }
}

function runningCount(runs: WorkerRun[]): number {
  const { length: count }: WorkerRun[] = runs.filter(({ running }) => running);

  return count;
}

function isFinished(phase: RunPhase): boolean {
  const finished: boolean = phase === 'finished';

  return finished;
}
