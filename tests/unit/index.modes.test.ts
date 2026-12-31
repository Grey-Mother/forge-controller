import { RunPollerOptions } from '../../src/runner/runner.types';
import { vi } from 'vitest';

const { env, modes, server, register, exit, K8sClient, create, logger } = vi.hoisted(() => ({
  env: {
    PORT: 4500,
    RUNNER_MAX_WORKERS: 1,
    RUNNER_STATION_CONSUMER_ENABLED: true,
    RUNNER_COMMAND_CONSUMER_ENABLED: true,
  },
  modes: {
    CONTROLLER_TOKEN: 'controller-token-secret',
    RUN_POLL_INTERVAL_MS: 5000,
    docker: false,
  },
  server: {
    on: vi.fn(),
    off: vi.fn(),
    once: vi.fn(),
    listen: vi.fn((_port: number, done: () => void): void => done()),
  },
  register: vi.fn<(options: { clients: unknown[] }) => void>(),
  exit: vi.fn(),
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
  // NOTE: kept across vi.resetModules(), so every boot calls the same mocks.
  create: {
    app: vi.fn((_debug?: object) => ({ callback: vi.fn() })),
    flow: vi.fn<(deps: object) => unknown>(() => vi.fn()),
    station: vi.fn(),
    command: vi.fn(),
    poller: vi.fn<(options: object) => void>(),
    pollerRun: vi.fn(),
    template: vi.fn(),
  },
  K8sClient: {
    init: vi.fn(),
    verifyAccess: vi.fn(),
    getBatchApi: vi.fn(),
    getCoreApi: vi.fn(),
  },
}));

vi.mock('../../src/helpers/env', () => ({ env }));
vi.mock('../../src/helpers/env.modes', () => ({
  modes,
  isPolling: () => true,
  isDocker: () => modes.docker,
}));

vi.mock('../../src/helpers/utils', () => ({ exit }));
vi.mock('../../src/helpers/logger', () => ({ logger }));
vi.mock('../../src/helpers/graceful-shutdown', () => ({ register, closeClients: vi.fn() }));
vi.mock('../../src/integrations/k8s/k8s.client', () => ({ K8sClient }));
vi.mock('../../src/integrations/k8s/k8s.template', () => ({
  AGENT_TYPE_RULE: '',
  GITHUB_ORG_RULE: '',
  isGithubOrg: vi.fn(),
  isAgentType: vi.fn(),
  loadJobTemplate: create.template,
  readDefaultModel: vi.fn(),
}));

vi.mock('../../src/runner/station.flow', () => ({ createStationFlow: create.flow }));
vi.mock('../../src/runner/command.consumer', () => ({ createCommandConsumer: create.command }));
vi.mock('../../src/runner/station.consumer', () => ({ createStationConsumer: create.station }));
vi.mock('../../src/runner/run-poller', () => ({
  RunPoller: class {
    run: () => void = create.pollerRun;

    constructor(options: object) {
      create.poller(options);
    }
  },
}));

vi.mock('../../src/app', () => ({ createApplication: create.app }));
vi.mock('http', () => ({ default: { createServer: () => server } }));

describe('When booting without Kafka', function () {
  type JobsModule = typeof import('../../src/integrations/k8s/k8s.jobs');

  const LISTENING_LOG: string = 'Server listening on port: 4500';
  const POLLING_OFF_LOG: string =
    'Polling for runs disabled (RUNNER_STATION_CONSUMER_ENABLED=false)';

  // NOTE: index.ts boots on import, so its modules are reset before each boot.
  async function boot(): Promise<void> {
    vi.resetModules();
    await vi.importActual('../../src/index');
    await vi.waitFor(() => expect(logger.info).toHaveBeenCalledWith(LISTENING_LOG));
  }

  beforeEach(function () {
    vi.clearAllMocks();
    env.RUNNER_STATION_CONSUMER_ENABLED = true;
    modes.docker = false;
  });

  it('should poll over the Kubernetes backend and build no Kafka consumer', async function () {
    await boot();
    await vi.waitFor(() => expect(create.pollerRun).toHaveBeenCalledTimes(1));

    const { JobsRepository }: JobsModule = await vi.importActual(
      '../../src/integrations/k8s/k8s.jobs',
    );

    const [[options]] = create.poller.mock.calls as [[RunPollerOptions]];
    const [[{ clients }]] = register.mock.calls;

    expect(options).toMatchObject({
      token: 'controller-token-secret',
      intervalMs: 5000,
      workers: expect.any(JobsRepository),
      flow: create.flow.mock.results[0]?.value,
    });

    expect(clients).toHaveLength(2);
    expect(create.app).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({ jobs: expect.any(JobsRepository) }),
    );

    expect(create.station).not.toHaveBeenCalled();
    expect(create.command).not.toHaveBeenCalled();
    expect(exit).not.toHaveBeenCalled();
  });

  it('should not poll when the station consumer is off', async function () {
    env.RUNNER_STATION_CONSUMER_ENABLED = false;
    await boot();
    await vi.waitFor(() => expect(logger.info).toHaveBeenCalledWith(POLLING_OFF_LOG));

    expect(create.poller).not.toHaveBeenCalled();
    expect(create.command).not.toHaveBeenCalled();
  });
});
