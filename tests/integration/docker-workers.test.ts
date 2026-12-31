import { dockerSettings, filesFolder, githubApp, stationRequest } from '../utils/docker-run';
import { ForgeApiClient } from '../../src/integrations/forge-api/forge-api.client';
import { DockerClient } from '../../src/integrations/docker/docker.client';
import { DockerSettings, WorkerRun } from '../../src/runner/runner.types';
import { createStationFlow } from '../../src/runner/station.flow';
import { DockerWorkers } from '../../src/runner/docker-workers';
import { StationFlow } from '../../src/runner/station.consumer';
import { TicketCheck } from '../../src/runner/ticket-check';
import { FakeForge, ForgeRun } from '../utils/fake-forge';
import { CapacityGate } from '../../src/runner/capacity';
import { RunPoller } from '../../src/runner/run-poller';
import { RunCheck } from '../../src/runner/run-check';
import { execFileSync } from 'child_process';
import { randomUUID } from 'crypto';
import { rmSync } from 'fs';
import { join } from 'path';
import { vi } from 'vitest';

// NOTE: logger pulls in env.ts, which hard-exits when a var is missing (no .env in CI).
const { logger } = vi.hoisted(() => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

vi.mock('../../src/helpers/logger', () => ({ logger }));
vi.mock('../../src/helpers/env', () => ({ env: {} }));

// NOTE: real containers, so a failed wait shows what a fake daemon cannot: ownership and cleanup.
describe('Runs as real Docker containers', function () {
  const WAIT: { timeout: number; interval: number } = { timeout: 60_000, interval: 250 };
  const TEST_TIMEOUT_MS: number = 150_000;
  const LONG_DEADLINE: number = 300;
  const INTERVAL_MS: number = 500;
  const STARTED: object = {
    user: 1000,
    workspace: 'workspace',
    meta: 'meta',
    token: '1',
    writeErrors: ['none', 'none', 'EROFS', 'EROFS'],
  };

  let prefix: string;
  let image: string;
  let folder: string;
  let forge: FakeForge;
  let forgeApiUrl: string;
  let client: DockerClient;
  let workers: DockerWorkers;
  let poller: RunPoller;

  // NOTE: the CLI builds the image and makes the network, which the controller never does itself.
  function docker(...args: string[]): string {
    const output: string = execFileSync('docker', args, { encoding: 'utf8' }).trim();

    return output;
  }

  function settingsOf(deadlineSeconds: number): DockerSettings {
    const settings: DockerSettings = dockerSettings(
      {
        AGENT_IMAGE: image,
        DOCKER_NETWORK: prefix,
        DOCKER_PREFIX: prefix,
        DOCKER_FILES_DIR: folder,
        AGENT_PREPARE_MEMORY_MB: 128,
        AGENT_MEMORY_MB: 128,
      },
      { forgeApiUrl, deadlineSeconds },
    );

    return settings;
  }

  async function startController(deadlineSeconds: number): Promise<void> {
    const forgeApi: ForgeApiClient = new ForgeApiClient({ baseUrl: forgeApiUrl, timeoutMs: 5000 });
    const retry: { retryIntervalMs: number } = { retryIntervalMs: INTERVAL_MS };

    const settings: DockerSettings = settingsOf(deadlineSeconds);
    const ticketCheck: TicketCheck = new TicketCheck(forgeApi, retry);
    const runCheck: RunCheck = new RunCheck(forgeApi, retry);

    workers = new DockerWorkers(client, settings);

    const capacity: CapacityGate = new CapacityGate(workers, { ...retry, maxWorkers: 1 });
    const flow: StationFlow = createStationFlow({
      ...retry,
      ticketCheck,
      runCheck,
      capacity,
      olderJobs: workers,
      jobCreator: workers,
      jobs: workers,
    });

    poller = new RunPoller({
      workers,
      forgeApi,
      flow,
      token: forge.token,
      intervalMs: INTERVAL_MS,
    });

    await workers.run();
    await poller.run();
  }

  // NOTE: asked of Docker itself, since no API of the controller lists what is left.
  async function expectNothingLeft(): Promise<void> {
    const labels: Record<string, string> = { 'forge.owner': prefix };

    await vi.waitFor(async () => {
      await expect(client.listContainers(labels)).resolves.toEqual([]);
      await expect(client.listVolumes(labels)).resolves.toEqual([]);
    }, WAIT);
  }

  beforeAll(async function () {
    prefix = `forge-test-${randomUUID().slice(0, 8)}`;
    image = `${prefix}:v1`;
    client = new DockerClient('/var/run/docker.sock');

    const context: string = join(__dirname, '../fixtures/docker-agent');
    const files: Record<string, string> = githubApp();

    folder = filesFolder(files);
    docker('build', '-q', '-t', image, context);
    docker('network', 'create', prefix);
    forge = new FakeForge();

    const port: number = await forge.listen();
    const gateway: string = docker(
      'network',
      'inspect',
      '-f',
      '{{(index .IPAM.Config 0).Gateway}}',
      prefix,
    );

    forgeApiUrl = `http://${gateway}:${port}`;
  }, 180_000);

  afterEach(async function () {
    await poller.close();
    await workers.close();

    const runs: WorkerRun[] = await workers.listRuns();

    for (const { runId } of runs) await workers.deleteRunning(runId);
  }, 60_000);

  afterAll(async function () {
    await forge.close();
    docker('network', 'rm', prefix);
    docker('image', 'rm', image);
    rmSync(folder, { recursive: true, force: true });
  });

  it(
    'should share the volumes between prepare and agent, and remove a run that reported',
    async function () {
      const run: ForgeRun = forge.add(stationRequest({ agent_type: 'reports' }));

      await startController(LONG_DEADLINE);
      await vi.waitFor(() => expect(run.status).toBe('succeeded'), WAIT);
      await expectNothingLeft();

      expect(run).toMatchObject({ status: 'succeeded', starts: [STARTED] });
      expect(run.error).toBeUndefined();
    },
    TEST_TIMEOUT_MS,
  );

  it(
    'should report an agent that ended without reporting, and not start it again',
    async function () {
      const run: ForgeRun = forge.add(stationRequest({ agent_type: 'dies' }));

      await startController(LONG_DEADLINE);
      await vi.waitFor(() => expect(run.status).toBe('failed'), WAIT);
      await expectNothingLeft();

      expect(run.error).toBe('The agent container ended without reporting: exit code 3');
      expect(run.starts).toEqual([STARTED]);
    },
    TEST_TIMEOUT_MS,
  );

  it(
    'should stop a run at its deadline and report it',
    async function () {
      const run: ForgeRun = forge.add(stationRequest({ agent_type: 'hangs' }));

      await startController(15);
      await vi.waitFor(() => expect(run.status).toBe('failed'), WAIT);
      await expectNothingLeft();

      expect(run.error).toBe('The run passed its deadline of 15 seconds');
      expect(run.starts).toEqual([STARTED]);
    },
    TEST_TIMEOUT_MS,
  );

  it(
    'should remove a run that ends in forge while its agent runs',
    async function () {
      const run: ForgeRun = forge.add(stationRequest({ agent_type: 'hangs' }));

      await startController(LONG_DEADLINE);
      await vi.waitFor(() => expect(run.starts).toEqual([STARTED]), WAIT);
      run.status = 'cancelled';
      await expectNothingLeft();

      expect(run.status).toBe('cancelled');
      expect(run.error).toBeUndefined();
    },
    TEST_TIMEOUT_MS,
  );
});
