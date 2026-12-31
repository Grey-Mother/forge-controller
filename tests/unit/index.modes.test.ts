import { RunPollerOptions } from '../../src/runner/runner.types';
import { vi } from 'vitest';

const { env, modes, server, register, exit, K8sClient, docker, create, logger } = vi.hoisted(
  () => ({
    env: {
      PORT: 4500,
      RUNNER_MAX_WORKERS: 1,
      RUNNER_JOB_ACTIVE_DEADLINE_SECONDS: 3300,
      FORGE_API_URL: 'http://forge:3000',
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
    docker: {
      env: { DOCKER_SOCKET_PATH: '/run/docker.sock' },
      load: vi.fn<(deadlineSeconds: number) => unknown>(),
      client: vi.fn<(socketPath: string) => void>(),
      workers: vi.fn<(client: object, settings: object) => void>(),
      verifyAccess: vi.fn<() => Promise<void>>(),
      run: vi.fn(),
    },
    K8sClient: {
      init: vi.fn(),
      verifyAccess: vi.fn(),
      getBatchApi: vi.fn(),
      getCoreApi: vi.fn(),
    },
  }),
);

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

vi.mock('../../src/helpers/env.docker', () => ({ loadDockerEnv: docker.load }));
vi.mock('../../src/integrations/docker/docker.client', () => ({
  DockerClient: class {
    constructor(socketPath: string) {
      docker.client(socketPath);
    }
  },
}));

vi.mock('../../src/runner/docker-workers', () => ({
  DockerWorkers: class {
    verifyAccess: () => Promise<void> = docker.verifyAccess;
    run: () => void = docker.run;

    constructor(client: object, settings: object) {
      docker.workers(client, settings);
    }
  },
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
    'Polling disabled (RUNNER_STATION_CONSUMER_ENABLED=false): no run is started, stopped or reported';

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
    docker.load.mockReturnValue(docker.env);
  });

  it('should poll over the Kubernetes backend and build no Kafka consumer', async function () {
    await boot();
    await vi.waitFor(() => expect(create.pollerRun).toHaveBeenCalledTimes(1));

    const { JobsRepository }: JobsModule = await vi.importActual(
      '../../src/integrations/k8s/k8s.jobs',
    );

    const [[options]]: [[RunPollerOptions]] = create.poller.mock.calls as [[RunPollerOptions]];
    const [[{ clients }]]: { clients: unknown[] }[][] = register.mock.calls;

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
    await vi.waitFor(() => expect(logger.warn).toHaveBeenCalledWith(POLLING_OFF_LOG));

    expect(create.poller).not.toHaveBeenCalled();
    expect(create.command).not.toHaveBeenCalled();
  });

  describe('with Docker', function () {
    beforeEach(function () {
      modes.docker = true;
    });

    it('should check Docker, watch and poll, and never touch Kubernetes', async function () {
      await boot();
      await vi.waitFor(() => expect(create.pollerRun).toHaveBeenCalledTimes(1));

      const [[options]]: [[RunPollerOptions]] = create.poller.mock.calls as [[RunPollerOptions]];
      const [[{ clients }]]: { clients: unknown[] }[][] = register.mock.calls;

      expect(docker.load).toHaveBeenCalledExactlyOnceWith(3300);
      expect(docker.client).toHaveBeenCalledExactlyOnceWith('/run/docker.sock');
      expect(docker.workers).toHaveBeenCalledExactlyOnceWith(expect.anything(), {
        docker: docker.env,
        deadlineSeconds: 3300,
        forgeApiUrl: 'http://forge:3000',
        maxWorkers: 1,
      });

      expect(create.flow).toHaveBeenCalledExactlyOnceWith(
        expect.objectContaining({
          jobCreator: options.workers,
          jobs: options.workers,
          olderJobs: options.workers,
        }),
      );

      expect(docker.verifyAccess).toHaveBeenCalledBefore(docker.run);
      expect(docker.run).toHaveBeenCalledTimes(1);
      expect(clients).toEqual([options.workers, expect.anything()]);
      expect(create.app).toHaveBeenCalledExactlyOnceWith(undefined);
      expect(create.template).not.toHaveBeenCalled();
      expect(K8sClient.init).not.toHaveBeenCalled();
      expect(K8sClient.verifyAccess).not.toHaveBeenCalled();
      expect(create.command).not.toHaveBeenCalled();
    });

    it('should exit when Docker cannot be used', async function () {
      docker.verifyAccess.mockRejectedValueOnce(new Error('no socket'));
      vi.resetModules();
      await vi.importActual('../../src/index');
      await vi.waitFor(() => expect(exit).toHaveBeenCalledExactlyOnceWith(1));

      expect(docker.run).not.toHaveBeenCalled();
      expect(server.listen).not.toHaveBeenCalled();
    });
  });
});
