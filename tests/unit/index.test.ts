import { createStationConsumer, StationFlow } from '../../src/runner/station.consumer';
import { GATEWAY_ROLE, PLAN_ROLE } from '../../src/runner/station.consumer';
import { createStationFlow } from '../../src/runner/station.flow';
import { StationConsumer } from '../../src/runner/runner.types';
import { Mock, vi } from 'vitest';

const { env, server, register, exit, K8sClient } = vi.hoisted(() => ({
  env: {
    PORT: 4500,
    RUNNER_STATION_CONSUMER_ENABLED: true,
    KAFKA_STATION_REQUESTED_TOPIC: 'forge.station.requested',
    KAFKA_IDLE_HEARTBEAT_INTERVAL: 10_000,
    KAFKA_SESSION_TIMEOUT: 30_000,
  },
  server: {
    on: vi.fn(),
    off: vi.fn(),
    once: vi.fn(),
    listen: vi.fn((_port: number, done: () => void): void => done()),
  },
  register: vi.fn<(options: { clients: unknown[] }) => void>(),
  exit: vi.fn(),
  K8sClient: {
    init: vi.fn(),
    verifyAccess: vi.fn(),
    getBatchApi: vi.fn(),
    getCoreApi: vi.fn(),
  },
}));

vi.mock('../../src/helpers/env', () => ({ env }));
vi.mock('../../src/helpers/utils', () => ({ exit }));
vi.mock('../../src/helpers/logger', () => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}));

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

vi.mock('../../src/runner/station.flow', () => ({ createStationFlow: vi.fn(() => vi.fn()) }));
vi.mock('../../src/runner/station.consumer', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../../src/runner/station.consumer')>()),
  createStationConsumer: vi.fn(),
}));

vi.mock('../../src/app', () => ({ createApplication: vi.fn(() => ({ callback: vi.fn() })) }));
vi.mock('http', () => ({ default: { createServer: () => server } }));

describe('When booting the server', function () {
  // NOTE: notes in `registeredAtRun` how many of `consumers` were registered when it ran
  function buildConsumer(consumers: StationConsumer[], registeredAtRun: number[]): StationConsumer {
    const consumer: StationConsumer = {
      shutdownPriority: 1,
      close: vi.fn(),
      run: vi.fn(async (): Promise<void> => {
        const [[{ clients }]] = register.mock.calls;
        const registered: StationConsumer[] = consumers.filter((each) => clients.includes(each));

        registeredAtRun.push(registered.length);
      }),
    };

    return consumer;
  }

  it('should create both station consumers over one flow, and register both before either runs', async function () {
    const consumers: StationConsumer[] = [];
    const registeredAtRun: number[] = [];
    const create: Mock<typeof createStationConsumer> = vi.mocked(createStationConsumer);

    create.mockImplementation((): StationConsumer => {
      const consumer: StationConsumer = buildConsumer(consumers, registeredAtRun);

      consumers.push(consumer);

      return consumer;
    });

    // NOTE: index.ts boots on import.
    await vi.importActual('../../src/index');
    await vi.waitFor(() => expect(registeredAtRun).toHaveLength(2));

    const options: object = {
      topic: env.KAFKA_STATION_REQUESTED_TOPIC,
      heartbeatIntervalMs: env.KAFKA_IDLE_HEARTBEAT_INTERVAL,
      sessionTimeoutMs: env.KAFKA_SESSION_TIMEOUT,
    };

    const [first, second]: { flow: StationFlow }[] = create.mock.calls.map(([given]) => given);

    expect(createStationFlow).toHaveBeenCalledTimes(1);
    expect(first.flow).toEqual(expect.any(Function));
    expect(first).toEqual({ ...options, flow: first.flow, role: GATEWAY_ROLE });
    expect(second).toEqual({ ...options, flow: first.flow, role: PLAN_ROLE });
    expect(registeredAtRun).toEqual([2, 2]);
    expect(consumers[0].run).toHaveBeenCalledTimes(1);
    expect(consumers[1].run).toHaveBeenCalledTimes(1);
    expect(exit).not.toHaveBeenCalled();
  });
});
