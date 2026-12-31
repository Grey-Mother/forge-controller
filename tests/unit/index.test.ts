import { StationConsumer } from '../../src/runner/runner.types';
import { vi } from 'vitest';

const { env, server, register, exit, K8sClient, create, logger } = vi.hoisted(() => ({
  env: {
    PORT: 4500,
    RUNNER_STATION_CONSUMER_ENABLED: true,
    RUNNER_COMMAND_CONSUMER_ENABLED: true,
    KAFKA_STATION_REQUESTED_TOPIC: 'forge.station.requested',
    KAFKA_STATION_COMMANDS_TOPIC: 'forge.station.commands',
    KAFKA_IDLE_HEARTBEAT_INTERVAL: 10_000,
    KAFKA_SESSION_TIMEOUT: 30_000,
    RUNNER_OLDER_JOB_WAIT_MS: 150_000,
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
    flow: vi.fn<(deps: { olderJobs: unknown }) => unknown>(() => vi.fn()),
    station: vi.fn<(options: { flow: unknown }) => unknown>(),
    command: vi.fn<(options: { topic: string; jobs: unknown }) => unknown>(),
  },
  K8sClient: {
    init: vi.fn(),
    verifyAccess: vi.fn(),
    getBatchApi: vi.fn(),
    getCoreApi: vi.fn(),
  },
}));

vi.mock('../../src/helpers/env', () => ({ env }));
vi.mock('../../src/helpers/utils', () => ({ exit }));
vi.mock('../../src/helpers/logger', () => ({ logger }));

vi.mock('../../src/helpers/graceful-shutdown', () => ({ register, closeClients: vi.fn() }));
vi.mock('../../src/integrations/k8s/k8s.client', () => ({ K8sClient }));
vi.mock('../../src/integrations/k8s/k8s.template', () => ({
  AGENT_TYPE_RULE: '',
  GITHUB_ORG_RULE: '',
  isGithubOrg: vi.fn(),
  isAgentType: vi.fn(),
  loadJobTemplate: vi.fn(),
  readDefaultModel: vi.fn(),
}));

vi.mock('../../src/runner/station.flow', () => ({ createStationFlow: create.flow }));
vi.mock('../../src/runner/command.consumer', () => ({ createCommandConsumer: create.command }));
vi.mock('../../src/runner/station.consumer', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../../src/runner/station.consumer')>()),
  createStationConsumer: create.station,
}));

vi.mock('../../src/app', () => ({ createApplication: vi.fn(() => ({ callback: vi.fn() })) }));
vi.mock('http', () => ({ default: { createServer: () => server } }));

describe('When booting the server', function () {
  type StationModule = typeof import('../../src/runner/station.consumer');
  type JobsModule = typeof import('../../src/integrations/k8s/k8s.jobs');
  type OlderJobsModule = typeof import('../../src/runner/older-jobs');
  type RunCheckModule = typeof import('../../src/runner/run-check');

  const LISTENING_LOG: string = 'Server listening on port: 4500';

  let built: StationConsumer[];
  // NOTE: for each consumer that ran, whether it and those built with it were registered by then.
  let registeredAtRun: boolean[];

  function buildConsumer(): StationConsumer {
    const consumer: StationConsumer = {
      shutdownPriority: 1,
      close: vi.fn(),
      run: vi.fn(async (): Promise<void> => {
        const [[{ clients }]] = register.mock.calls;
        const registered: boolean = built.every((each) => clients.includes(each));

        registeredAtRun.push(registered);
      }),
    };

    built.push(consumer);

    return consumer;
  }

  // NOTE: index.ts boots on import, so its modules are reset before each boot.
  async function boot(consumers: number): Promise<void> {
    vi.resetModules();
    await vi.importActual('../../src/index');
    await vi.waitFor(() => expect(logger.info).toHaveBeenCalledWith(LISTENING_LOG));
    await vi.waitFor(() => expect(registeredAtRun).toHaveLength(consumers));
  }

  beforeEach(function () {
    vi.clearAllMocks();
    built = [];
    registeredAtRun = [];
    env.RUNNER_STATION_CONSUMER_ENABLED = true;
    env.RUNNER_COMMAND_CONSUMER_ENABLED = true;
    create.station.mockImplementation(buildConsumer);
    create.command.mockImplementation(buildConsumer);
  });

  it('should create both station consumers over one flow', async function () {
    await boot(3);

    const { GATEWAY_ROLE, PLAN_ROLE }: StationModule = await vi.importActual(
      '../../src/runner/station.consumer',
    );

    const options: object = {
      topic: env.KAFKA_STATION_REQUESTED_TOPIC,
      heartbeatIntervalMs: env.KAFKA_IDLE_HEARTBEAT_INTERVAL,
      sessionTimeoutMs: env.KAFKA_SESSION_TIMEOUT,
    };

    const calls: { flow: unknown }[] = create.station.mock.calls.map(([given]) => given);
    const flow: unknown = create.flow.mock.results[0]?.value;

    expect(create.flow).toHaveBeenCalledTimes(1);
    expect(flow).toEqual(expect.any(Function));
    expect(calls).toEqual([
      { ...options, flow, role: GATEWAY_ROLE },
      { ...options, flow, role: PLAN_ROLE },
    ]);
  });

  it('should give the flow a run check and the Jobs repository', async function () {
    await boot(3);

    const { RunCheck }: RunCheckModule = await vi.importActual('../../src/runner/run-check');
    const { JobsRepository }: JobsModule = await vi.importActual(
      '../../src/integrations/k8s/k8s.jobs',
    );

    expect(create.flow).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        runCheck: expect.any(RunCheck),
        jobs: expect.any(JobsRepository),
      }),
    );
  });

  it('should give the flow an OlderJobs with the configured wait', async function () {
    await boot(3);

    const { OlderJobs }: OlderJobsModule = await vi.importActual('../../src/runner/older-jobs');
    const [[deps]]: { olderJobs: unknown }[][] = create.flow.mock.calls;

    expect(deps.olderJobs).toBeInstanceOf(OlderJobs);
    expect(deps.olderJobs).toMatchObject({ config: { maxWaitMs: 150_000 } });
  });

  it('should give the command consumer its topic and the Jobs repository', async function () {
    await boot(3);

    const { JobsRepository }: JobsModule = await vi.importActual(
      '../../src/integrations/k8s/k8s.jobs',
    );

    expect(create.command).toHaveBeenCalledExactlyOnceWith({
      topic: 'forge.station.commands',
      jobs: expect.any(JobsRepository),
    });
  });

  it.each([
    { station: true, command: true, stations: 2, commands: 1 },
    { station: true, command: false, stations: 2, commands: 0 },
    { station: false, command: true, stations: 0, commands: 1 },
    { station: false, command: false, stations: 0, commands: 0 },
  ])(
    'should run only the enabled consumers, each registered first (station $station, command $command)',
    async function ({ station, command, stations, commands }) {
      const total: number = stations + commands;
      const stationOff: string =
        'station.requested consumer disabled (RUNNER_STATION_CONSUMER_ENABLED=false)';
      const commandOff: string =
        'Station command consumer disabled (RUNNER_COMMAND_CONSUMER_ENABLED=false)';

      env.RUNNER_STATION_CONSUMER_ENABLED = station;
      env.RUNNER_COMMAND_CONSUMER_ENABLED = command;
      await boot(total);

      const logged: unknown[] = logger.info.mock.calls.map(([line]) => line);

      expect(create.station).toHaveBeenCalledTimes(stations);
      expect(create.command).toHaveBeenCalledTimes(commands);
      expect(registeredAtRun).toEqual(built.map(() => true));
      expect(logged.includes(stationOff)).toBe(!station);
      expect(logged.includes(commandOff)).toBe(!command);
      expect(exit).not.toHaveBeenCalled();
    },
  );
});
