import { dockerSettings, filesFolder, githubApp, stationRequest } from '../utils/docker-run';
import { StationJobResult, WorkerRun } from '../../src/runner/runner.types';
import { DockerClient } from '../../src/integrations/docker/docker.client';
import { DockerSettings, RunRequest } from '../../src/runner/runner.types';
import { StationRequested } from '../../src/runner/station.message';
import { createStationFlow } from '../../src/runner/station.flow';
import { DockerWorkers } from '../../src/runner/docker-workers';
import { StationFlow } from '../../src/runner/station.consumer';
import { FakeAnswer, FakeDocker } from '../utils/fake-docker';
import { CapacityGate } from '../../src/runner/capacity';
import { olderJobsDeleted } from '../utils/metrics';
import { Sleep } from '../../src/runner/sleep';
import { randomUUID } from 'crypto';
import { rmSync } from 'fs';
import { vi } from 'vitest';

// NOTE: logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
const { logger } = vi.hoisted(() => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

vi.mock('../../src/helpers/logger', () => ({ logger }));
// NOTE: the flow comes with the Kafka consumer's types, whose module reads its settings on import.
vi.mock('../../src/helpers/env', () => ({ env: {} }));

describe('DockerWorkers', function () {
  const DEADLINE_SECONDS: number = 3300;
  const DEADLINE_REASON: string = 'The run passed its deadline of 3300 seconds';
  const NOT_STARTED_REASON: string =
    'The agent container was not started within the deadline of 3300 seconds';

  const ENDED: string = 'container ended without reporting: exit code';
  const FINISHED_LOG: string = 'Run finished';

  let docker: FakeDocker;
  let folder: string;
  let settings: DockerSettings;
  let request: StationRequested;
  let prepare: string;
  let agent: string;
  let wake: () => void;
  let rounds: number;
  let workers: DockerWorkers;

  // NOTE: each check of the watch ends here, until the test starts the next one.
  const roundSleep: Sleep = async (_ms, signal) => {
    await new Promise<void>((resolve, reject) => {
      wake = resolve;
      rounds += 1;
      signal?.addEventListener('abort', () => reject(signal.reason));
    });
  };

  function isPull(call: string): boolean {
    const pull: boolean = call === 'POST /images/create';

    return pull;
  }

  function isCreate(call: string): boolean {
    const create: boolean = call === 'POST /containers/create';

    return create;
  }

  function build(): DockerWorkers {
    const built: DockerWorkers = new DockerWorkers(
      new DockerClient(docker.socketPath),
      settings,
      roundSleep,
    );

    return built;
  }

  // NOTE: one check of the watch: the first starts it, a later one wakes it.
  async function check(): Promise<void> {
    const count: number = rounds + 1;

    if (rounds) wake();
    else await workers.run();

    await vi.waitFor(() => expect(rounds).toBe(count), { interval: 1 });
  }

  async function restart(): Promise<void> {
    await workers.close();
    rounds = 0;
    workers = build();
  }

  function age(seconds: number): void {
    for (const container of docker.containers.values())
      container.created = new Date(Date.now() - seconds * 1000);
  }

  function changes(): string[] {
    const calls: string[] = docker.calls.filter((call) => !call.startsWith('GET'));

    return calls;
  }

  function failOnce(call: string): void {
    let failed: boolean = false;

    docker.intercept = (own): FakeAnswer | undefined => {
      if (failed || own !== call) return undefined;

      failed = true;

      return { status: 500, body: { message: 'broken' } };
    };
  }

  function expectNothingLeft(): void {
    expect([...docker.containers.keys()]).toEqual([]);
    expect([...docker.volumes.keys()]).toEqual([]);
  }

  beforeEach(async function () {
    vi.clearAllMocks();
    rounds = 0;
    docker = new FakeDocker();
    docker.images.add('agent:v1');
    await docker.listen();
    folder = filesFolder(githubApp());
    settings = dockerSettings(
      { DOCKER_FILES_DIR: folder },
      { deadlineSeconds: DEADLINE_SECONDS, maxWorkers: 1 },
    );

    request = stationRequest();
    prepare = `forge-${request.run_id}-prepare`;
    agent = `forge-${request.run_id}-agent`;
    workers = build();
  });

  afterEach(async function () {
    vi.restoreAllMocks();
    await workers.close();
    await docker.close();
    rmSync(folder, { recursive: true, force: true });
  });

  describe('verifyAccess', function () {
    beforeEach(function () {
      vi.spyOn(process, 'getuid').mockReturnValue(1000);
    });

    it('should pass when Docker, the network and the files are there', async function () {
      await expect(workers.verifyAccess()).resolves.toBeUndefined();
    });

    it('should reject a network that does not exist', async function () {
      docker.networks.clear();

      await expect(workers.verifyAccess()).rejects.toMatchObject({
        message: 'Docker GET /networks/forge failed: 404 forge not found',
      });
    });

    it('should reject files that are not there', async function () {
      rmSync(folder, { recursive: true });

      await expect(workers.verifyAccess()).rejects.toMatchObject({
        message: `User 1000 cannot read '${folder}/github-app/app-id'`,
      });
    });
  });

  describe('createForStation', function () {
    it('should prepare the volumes, make both containers and start prepare', async function () {
      const run: string = `forge-${request.run_id}`;
      const result: StationJobResult = await workers.createForStation(request);

      expect(result).toEqual({ name: agent, created: true });
      expect(changes()).toEqual([
        'POST /volumes/create',
        'POST /volumes/create',
        'POST /volumes/create',
        'POST /volumes/create',
        'POST /containers/create',
        `POST /containers/${run}-volumes/start`,
        `POST /containers/${run}-volumes/wait`,
        `DELETE /containers/${run}-volumes`,
        'POST /containers/create',
        'POST /containers/create',
        `POST /containers/${prepare}/start`,
      ]);

      expect([...docker.containers.keys()]).toEqual([agent, prepare]);
      expect(docker.container(agent).state).toBe('created');
      expect(docker.volumes.size).toBe(4);
    });

    it('should pull the image only when it is missing', async function () {
      docker.images.clear();
      settings = { ...settings, maxWorkers: 2 };
      workers = build();
      await workers.createForStation(request);
      await workers.createForStation(stationRequest());

      expect(docker.calls.filter(isPull)).toHaveLength(1);
    });

    it('should make nothing when the pull fails', async function () {
      docker.images.clear();
      docker.intercept = (call) =>
        isPull(call) ? { status: 200, body: '{"error":"denied"}' } : undefined;

      await expect(workers.createForStation(request)).rejects.toMatchObject({
        message: 'Docker POST /images/create failed: agent:v1: denied',
      });

      expectNothingLeft();
    });

    it('should make one set of containers for two starts of one run', async function () {
      settings = { ...settings, maxWorkers: 5 };
      workers = build();

      const results: StationJobResult[] = await Promise.all([
        workers.createForStation(request),
        workers.createForStation({ ...request, run_id: request.run_id.toUpperCase() }),
      ]);

      const created: boolean[] = results.map((result) => result.created);

      // NOTE: which start gets the lock first is not fixed.
      expect(created.toSorted()).toEqual([false, true]);
      expect(docker.containers.size).toBe(2);
    });

    it('should make one run when two starts see one free slot', async function () {
      const results: PromiseSettledResult<StationJobResult>[] = await Promise.allSettled([
        workers.createForStation(request),
        workers.createForStation(stationRequest()),
      ]);

      // NOTE: which start gets the lock first is not fixed.
      const [first, second]: PromiseSettledResult<StationJobResult>[] = results.toSorted((a, b) =>
        a.status.localeCompare(b.status),
      );

      expect(first).toMatchObject({ status: 'fulfilled', value: { created: true } });
      expect(second).toMatchObject({
        status: 'rejected',
        reason: { message: 'No free worker: 1 of 1 are running' },
      });

      expect(docker.containers.size).toBe(2);
    });

    it.each([
      { step: 'the volumes', call: () => 'POST /volumes/create' },
      { step: 'the first container', call: () => 'POST /containers/create' },
      {
        step: 'the start of chown',
        call: () => `POST /containers/forge-${request.run_id}-volumes/start`,
      },
      {
        step: 'the wait for chown',
        call: () => `POST /containers/forge-${request.run_id}-volumes/wait`,
      },
      {
        step: 'the removal of chown',
        call: () => `DELETE /containers/forge-${request.run_id}-volumes`,
      },
      { step: 'the start of prepare', call: () => `POST /containers/${prepare}/start` },
    ])('should leave nothing behind when $step fails', async function ({ call }) {
      const failing: string = call();

      failOnce(failing);

      await expect(workers.createForStation(request)).rejects.toMatchObject({
        message: `Docker ${failing} failed: 500 broken`,
      });

      expectNothingLeft();
    });

    it.each([
      { made: 'the agent', before: 1 },
      { made: 'prepare', before: 2 },
    ])('should leave nothing behind when $made cannot be made', async function ({ before }) {
      let creates: number = 0;

      docker.intercept = (call) => {
        if (!isCreate(call)) return undefined;

        creates += 1;

        const broken: FakeAnswer = { status: 500, body: { message: 'broken' } };
        const answer: FakeAnswer | undefined = creates > before ? broken : undefined;

        return answer;
      };

      await expect(workers.createForStation(request)).rejects.toMatchObject({
        message: 'Docker POST /containers/create failed: 500 broken',
      });

      expectNothingLeft();
    });

    it('should fail and leave nothing behind when chown fails', async function () {
      docker.chownExitCode = 1;

      await expect(workers.createForStation(request)).rejects.toThrow(
        'Could not prepare the volumes: chown exit code 1',
      );

      expectNothingLeft();
    });

    it('should keep the watch away from a run that is still being made', async function () {
      const start: Promise<StationJobResult> = workers.createForStation(request);

      // NOTE: from here the start holds the lock.
      await vi.waitFor(() => expect(docker.calls).toContain('POST /volumes/create'), {
        interval: 1,
      });

      await check();

      const { created }: StationJobResult = await start;
      const deletes: string[] = changes().filter((call) => call.startsWith('DELETE'));

      expect(created).toBe(true);
      expect(deletes).toEqual([`DELETE /containers/forge-${request.run_id}-volumes`]);
      expect(docker.containers.size).toBe(2);
      expect(docker.volumes.size).toBe(4);
    });

    it('should throw the error of the start when the removal fails too', async function () {
      docker.intercept = (call) =>
        call.includes(prepare) && !call.startsWith('GET')
          ? { status: 500, body: { message: call } }
          : undefined;

      await expect(workers.createForStation(request)).rejects.toMatchObject({
        message: `Docker POST /containers/${prepare}/start failed: 500 POST /containers/${prepare}/start`,
      });

      expect(logger.error).toHaveBeenCalledExactlyOnceWith(
        { runId: request.run_id, err: expect.any(Error) },
        'Could not remove a failed start; the watch tries again',
      );

      docker.intercept = () => undefined;
      await check();
      expectNothingLeft();
    });
  });

  describe('clear', function () {
    const REMOVED_LOG: string = 'Removed an older run of the ticket';

    function isVolumeCreate(call: string): boolean {
      const matches: boolean = call === 'POST /volumes/create';

      return matches;
    }

    let older: StationRequested;
    let olderNames: string[];
    let stop: AbortController;
    let run: RunRequest;
    let deleted: number;

    beforeEach(async function () {
      older = stationRequest({ ticket_id: request.ticket_id });
      olderNames = [`forge-${older.run_id}-agent`, `forge-${older.run_id}-prepare`];
      stop = new AbortController();
      run = { ticketId: request.ticket_id, runId: request.run_id, requestId: randomUUID() };
      settings = { ...settings, maxWorkers: 3 };
      workers = build();
      await workers.createForStation(older);
      docker.calls = [];
      deleted = await olderJobsDeleted();
    });

    it.each([
      { label: 'the same case', format: (id: string): string => id },
      { label: 'another case', format: (id: string): string => id.toUpperCase() },
    ])('should remove an older run whose ticket id has $label', async function ({ format }) {
      const ticketId: string = format(request.ticket_id);

      await workers.clear({ ...run, ticketId }, stop.signal);

      expectNothingLeft();
      expect(changes()[0]).toBe(`POST /containers/forge-${older.run_id}-prepare/stop`);
      await expect(olderJobsDeleted()).resolves.toBe(deleted + 1);
      expect(logger.info).toHaveBeenCalledExactlyOnceWith(
        {
          removed: olderNames,
          ticketId,
          oldRunId: older.run_id,
          newRunId: request.run_id,
          requestId: run.requestId,
        },
        REMOVED_LOG,
      );
    });

    it('should match a run that was started with an upper-case ticket id', async function () {
      const ticketId: string = randomUUID();
      const upper: StationRequested = stationRequest({ ticket_id: ticketId.toUpperCase() });

      await workers.createForStation(upper);
      await workers.clear({ ...run, ticketId }, stop.signal);

      expect([...docker.containers.keys()]).toEqual(olderNames);
    });

    it('should leave the run itself and the runs of other tickets', async function () {
      await workers.createForStation(stationRequest());

      const runId: string = older.run_id.toUpperCase();

      docker.calls = [];
      await workers.clear({ ...run, runId }, stop.signal);

      expect(changes()).toEqual([]);
    });

    it('should remove a finished run, and not count it as running', async function () {
      docker.exit(`forge-${older.run_id}-prepare`, 1);
      await workers.clear(run, stop.signal);

      expectNothingLeft();
      await expect(olderJobsDeleted()).resolves.toBe(deleted);
    });

    it('should not remove a run that starts while it waits for the lock', async function () {
      const newer: StationRequested = stationRequest({ ticket_id: request.ticket_id });
      const hold: PromiseWithResolvers<undefined> = Promise.withResolvers<undefined>();

      docker.intercept = (call) => (isVolumeCreate(call) ? hold.promise : undefined);

      const start: Promise<StationJobResult> = workers.createForStation(newer);

      // NOTE: from here the newer start holds the lock and has no containers yet.
      await vi.waitFor(() => expect(docker.calls.some(isVolumeCreate)).toBe(true), { interval: 1 });
      docker.calls = [];

      const clearing: Promise<void> = workers.clear(run, stop.signal);

      await vi.waitFor(() => expect(docker.calls).toContain('GET /containers/json'), {
        interval: 1,
      });

      hold.resolve(undefined);
      await Promise.all([start, clearing]);

      expect([...docker.containers.keys()]).toEqual([
        `forge-${newer.run_id}-agent`,
        `forge-${newer.run_id}-prepare`,
      ]);
    });

    it('should not count or log a run that something else removed first', async function () {
      const removing: Promise<string[]> = workers.deleteRunning(older.run_id);

      await Promise.all([removing, workers.clear(run, stop.signal)]);

      expectNothingLeft();
      await expect(olderJobsDeleted()).resolves.toBe(deleted);
      expect(logger.info).not.toHaveBeenCalled();
    });

    it('should leave the next older run when it is stopped during a removal', async function () {
      const second: StationRequested = stationRequest({ ticket_id: request.ticket_id });
      const reason: Error = new Error('stopped');

      await workers.createForStation(second);
      docker.intercept = (call): undefined => {
        if (call.endsWith('/stop')) stop.abort(reason);
      };

      await expect(workers.clear(run, stop.signal)).rejects.toBe(reason);
      expect(docker.containers.size).toBe(2);
    });

    it('should remove nothing once it is stopped', async function () {
      const reason: Error = new Error('stopped');

      stop.abort(reason);

      await expect(workers.clear(run, stop.signal)).rejects.toBe(reason);
      expect(docker.calls).toEqual([]);
    });

    it('should reject when it is stopped during the removal', async function () {
      const reason: Error = new Error('stopped');

      docker.intercept = (call): undefined => {
        if (call.endsWith('/stop')) stop.abort(reason);
      };

      await expect(workers.clear(run, stop.signal)).rejects.toBe(reason);
    });

    describe('in the station flow', function () {
      let flow: StationFlow;

      beforeEach(function () {
        flow = createStationFlow({
          ticketCheck: {
            waitForTicket: async ({ ticketId: id }) => ({
              id,
              key: 'GM-42',
              title: 't',
              status: 'ready',
              repositories: [],
            }),
          },
          runCheck: { isOpen: async () => true },
          capacity: new CapacityGate(workers, { maxWorkers: 3, retryIntervalMs: 1 }),
          olderJobs: workers,
          jobCreator: workers,
          jobs: workers,
          retryIntervalMs: 1,
        });
      });

      it('should have removed the older run before it creates the new one', async function () {
        await flow(request, { requestId: run.requestId, signal: stop.signal });

        const removal: number = docker.calls.indexOf(`DELETE /containers/${olderNames[0]}`);
        const create: number = docker.calls.findIndex(isCreate);

        expect(removal).toBeGreaterThan(-1);
        expect(create).toBeGreaterThan(removal);
        expect([...docker.containers.keys()]).toEqual([agent, prepare]);
      });

      it('should not create the new run when the removal fails', async function () {
        failOnce(`POST /containers/${olderNames[1]}/stop`);

        await expect(
          flow(request, { requestId: run.requestId, signal: stop.signal }),
        ).rejects.toMatchObject({
          message: `Docker POST /containers/${olderNames[1]}/stop failed: 500 broken`,
        });

        expect(docker.calls.filter(isCreate)).toEqual([]);
        expect([...docker.containers.keys()]).toEqual(olderNames);
      });
    });
  });

  describe('stopStarts', function () {
    it('should stop a pull in progress and make nothing', async function () {
      docker.images.clear();
      docker.pullEnds = false;

      const start: Promise<StationJobResult> = workers.createForStation(request);

      await vi.waitFor(() => expect(docker.calls.some(isPull)).toBe(true), { interval: 1 });
      workers.stopStarts();

      await expect(start).rejects.toMatchObject({
        message: 'Docker POST /images/create failed: stopped before it finished',
      });

      expectNothingLeft();
    });

    it('should not start a run whose image was ready as the shutdown began', async function () {
      docker.intercept = (call): undefined => {
        if (call.startsWith('GET /images/')) workers.stopStarts();
      };

      await expect(workers.createForStation(request)).rejects.toThrow(
        'controller is shutting down',
      );

      expect(changes()).toEqual([]);
    });
  });

  describe('watch', function () {
    beforeEach(async function () {
      await workers.createForStation(request);
      docker.calls = [];
    });

    it('should wait while prepare runs', async function () {
      await check();

      expect(changes()).toEqual([]);
      await expect(workers.listRuns()).resolves.toEqual([{ runId: request.run_id, running: true }]);
      await expect(workers.countRunning()).resolves.toBe(1);
    });

    it('should start the agent once prepare succeeded, and then wait', async function () {
      docker.exit(prepare, 0);
      await expect(workers.listRuns()).resolves.toEqual([{ runId: request.run_id, running: true }]);
      await check();
      await check();

      expect(changes()).toEqual([`POST /containers/${agent}/start`]);
      await expect(workers.listRuns()).resolves.toEqual([{ runId: request.run_id, running: true }]);
    });

    it('should remove a run whose prepare never started', async function () {
      docker.container(prepare).state = 'created';
      await expect(workers.listRuns()).resolves.toEqual([
        { runId: request.run_id, running: false },
      ]);

      await check();
      expectNothingLeft();
    });

    it.each([
      { missing: 'prepare', name: () => prepare },
      { missing: 'the agent', name: () => agent },
    ])('should remove a run without $missing', async function ({ name }) {
      const gone: string = name();

      docker.containers.delete(gone);
      await check();
      expectNothingLeft();
    });

    it('should leave a running agent alone when its prepare was pruned', async function () {
      docker.exit(prepare, 0);
      await check();
      docker.containers.delete(prepare);
      docker.calls = [];
      await check();

      expect(changes()).toEqual([]);
      await expect(workers.listRuns()).resolves.toEqual([{ runId: request.run_id, running: true }]);

      docker.exit(agent, 3);

      await expect(workers.listRuns()).resolves.toEqual([
        {
          runId: request.run_id,
          running: false,
          failure: { ticketId: request.ticket_id, reason: `The agent ${ENDED} 3` },
        },
      ]);
    });

    it('should remove volumes whose run has no container, and no others', async function () {
      const runId: string = randomUUID();

      docker.volumes.set('loose', { 'forge.owner': 'forge', 'forge.run-id': runId });
      docker.volumes.set('foreign', { 'forge.owner': 'other', 'forge.run-id': runId });
      await check();

      expect(changes()).toEqual(['DELETE /volumes/loose']);
      expect(docker.volumes.has('foreign')).toBe(true);
    });

    it('should never touch the containers of another prefix', async function () {
      docker.container(prepare).state = 'created';
      settings = dockerSettings({ DOCKER_FILES_DIR: folder, DOCKER_PREFIX: 'other' });
      await restart();
      await check();

      expect(changes()).toEqual([]);
      await expect(workers.listRuns()).resolves.toEqual([]);
    });

    it.each([
      { label: 'prepare', running: () => prepare },
      { label: 'the agent', running: () => agent },
    ])('should stop $label past the deadline, and say so', async function ({ running }) {
      const name: string = running();

      if (name === agent) {
        docker.exit(prepare, 0);
        await check();
      }

      age(DEADLINE_SECONDS);
      await expect(workers.countRunning()).resolves.toBe(1);
      docker.calls = [];
      await check();

      expect(changes()).toEqual([`POST /containers/${name}/stop`]);
      await expect(workers.listRuns()).resolves.toEqual([
        {
          runId: request.run_id,
          running: false,
          failure: { ticketId: request.ticket_id, reason: DEADLINE_REASON },
        },
      ]);
    });

    it('should never start the agent past the deadline', async function () {
      docker.exit(prepare, 0);
      age(DEADLINE_SECONDS);
      await check();

      const [run]: WorkerRun[] = await workers.listRuns();

      expect(changes()).toEqual([]);
      expect(run.failure?.reason).toBe(NOT_STARTED_REASON);
    });

    it.each([
      { label: 'out of memory', code: 137, oom: true, end: '137, out of memory' },
      { label: 'with another exit code', code: 2, oom: false, end: '2' },
      { label: 'with exit code 0', code: 0, oom: false, end: '0' },
    ])('should give the reason of an agent that ended $label', async function (row) {
      const { code, oom, end }: typeof row = row;

      docker.exit(prepare, 0);
      await check();
      docker.exit(agent, code, oom);
      docker.calls = [];
      await check();
      await check();

      expect(changes()).toEqual([]);
      await expect(workers.countRunning()).resolves.toBe(0);
      await expect(workers.listRuns()).resolves.toEqual([
        {
          runId: request.run_id,
          running: false,
          failure: { ticketId: request.ticket_id, reason: `The agent ${ENDED} ${end}` },
        },
      ]);

      const lines: unknown[][] = logger.info.mock.calls.filter(([, text]) => text === FINISHED_LOG);

      expect(lines).toEqual([
        [
          {
            runId: request.run_id,
            ticketId: request.ticket_id,
            container: agent,
            exitCode: code,
            oomKilled: oom,
          },
          FINISHED_LOG,
        ],
      ]);
    });

    it('should keep the reason of a failed prepare, also after the deadline', async function () {
      docker.exit(prepare, 1);
      docker.container(prepare).finished = new Date(Date.now() - DEADLINE_SECONDS * 1000);
      age(DEADLINE_SECONDS + 60);
      await check();

      const [run]: WorkerRun[] = await workers.listRuns();

      expect(changes()).toEqual([]);
      expect(run.failure?.reason).toBe(`The prepare ${ENDED} 1`);
    });

    it('should go on after an error, and log it once per run', async function () {
      docker.exit(prepare, 0);
      docker.intercept = (call) =>
        call.endsWith('/start') ? { status: 500, body: { message: 'broken' } } : undefined;

      await check();
      await check();

      expect(logger.error).toHaveBeenCalledTimes(1);
      docker.intercept = () => undefined;
      await check();

      expect(docker.container(agent).state).toBe('running');
    });

    it('should go on with the other runs when one fails', async function () {
      const other: StationRequested = stationRequest();
      const otherAgent: string = `forge-${other.run_id}-agent`;

      settings = { ...settings, maxWorkers: 2 };
      workers = build();
      await workers.createForStation(other);
      docker.exit(prepare, 0);
      docker.exit(`forge-${other.run_id}-prepare`, 0);
      docker.volumes.set('loose', { 'forge.owner': 'forge', 'forge.run-id': randomUUID() });
      failOnce(`POST /containers/${agent}/start`);
      await check();

      expect(docker.container(agent).state).toBe('created');
      expect(docker.container(otherAgent).state).toBe('running');
      expect(docker.volumes.has('loose')).toBe(false);
    });

    it('should go on when Docker did not answer a check', async function () {
      failOnce('GET /containers/json');
      docker.exit(prepare, 0);
      await check();

      expect(logger.error).toHaveBeenCalledTimes(1);

      await check();

      expect(docker.container(agent).state).toBe('running');
    });
  });

  describe('after a restart', function () {
    beforeEach(async function () {
      await workers.createForStation(request);
    });

    it('should leave the agent running on close and go on with the run', async function () {
      docker.exit(prepare, 0);
      docker.calls = [];
      await restart();

      expect(changes()).toEqual([]);

      await check();

      expect(changes()).toEqual([`POST /containers/${agent}/start`]);
    });

    it('should keep the deadline', async function () {
      age(DEADLINE_SECONDS);
      await restart();
      await check();

      expect(docker.container(prepare).state).toBe('exited');
    });

    it('should not start a finished run again', async function () {
      docker.exit(prepare, 0);
      await check();
      docker.exit(agent, 137);
      await restart();
      await check();

      const { created }: StationJobResult = await workers.createForStation(request);

      expect(created).toBe(false);
      expect(docker.container(agent).state).toBe('exited');
    });

    it('should remove a half-made run, so it can start again', async function () {
      docker.container(prepare).state = 'created';
      await restart();
      await check();

      const { created }: StationJobResult = await workers.createForStation(request);

      expect(created).toBe(true);
    });
  });

  describe('deleteRunning', function () {
    it('should stop what runs and remove the containers and volumes of that run only', async function () {
      const other: StationRequested = stationRequest();

      settings = { ...settings, maxWorkers: 2 };
      workers = build();
      await workers.createForStation(request);
      await workers.createForStation(other);
      docker.calls = [];

      const removed: string[] = await workers.deleteRunning(request.run_id.toUpperCase());

      expect(removed.toSorted()).toEqual([agent, prepare]);
      expect(changes()[0]).toBe(`POST /containers/${prepare}/stop`);
      expect([...docker.containers.keys()].every((name) => name.includes(other.run_id))).toBe(true);
      expect(docker.containers.size).toBe(2);
      expect(docker.volumes.size).toBe(4);
    });

    it('should do nothing for a run without containers', async function () {
      await expect(workers.deleteRunning(randomUUID())).resolves.toEqual([]);
      expect(changes()).toEqual([]);
    });

    it('should wait for a start in progress, then remove it', async function () {
      const start: Promise<StationJobResult> = workers.createForStation(request);

      // NOTE: from here the start holds the lock.
      await vi.waitFor(() => expect(docker.calls).toContain('POST /volumes/create'), {
        interval: 1,
      });

      const removed: string[] = await workers.deleteRunning(request.run_id);
      const { created }: StationJobResult = await start;

      expect(created).toBe(true);
      expect(removed.toSorted()).toEqual([agent, prepare]);
      expectNothingLeft();
    });
  });
});
