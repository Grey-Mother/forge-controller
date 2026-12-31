import { vi } from 'vitest';

// NOTE: envalid binds console.error when it is first imported, so it is replaced before that.
const { report } = vi.hoisted(() => {
  const report = vi.fn();

  console.error = report;

  return { report };
});

// NOTE: keeps a developer's .env out, so only the values below count.
vi.mock('dotenv', () => ({ default: { config: vi.fn() } }));

describe('env: modes', function () {
  type Values = Record<string, string | undefined>;
  type EnvModule = { env: Record<string, unknown> };
  type ModesModule = { modes: Record<string, unknown> };

  const KAFKA_KEYS: string[] = [
    'KAFKA_HOST',
    'KAFKA_ACKS',
    'KAFKA_BASE_GROUP_ID',
    'KAFKA_SESSION_TIMEOUT',
    'KAFKA_IDLE_HEARTBEAT_INTERVAL',
    'KAFKA_STATION_REQUESTED_TOPIC',
    'KAFKA_STATION_COMMANDS_TOPIC',
  ];

  const K8S_KEYS: string[] = [
    'K8S_NAMESPACE',
    'K8S_IN_CLUSTER',
    'K8S_MANAGED_BY_LABEL',
    'K8S_LABEL_PREFIX',
    'K8S_JOB_TTL_AFTER_FINISHED_SECONDS',
    'K8S_JOB_TEMPLATE_PATH',
    'K8S_REQUEST_TIMEOUT_MS',
  ];

  const MODE_KEYS: string[] = [
    'RUN_QUEUE',
    'RUNNER_BACKEND',
    'RUN_POLL_INTERVAL_MS',
    'CONTROLLER_TOKEN',
  ];

  const COMMON: Values = {
    CLUSTER: 'local',
    LOG_LEVEL: 'info',
    APP_NAME: 'forge-controller',
    PORT: '4500',
    HTTP_TIMEOUT: '30000',
    SERVER_KEEP_ALIVE_TIMEOUT: '60000',
    SERVER_SHUTDOWN_TIMEOUT: '1',
    SERVER_SHUTDOWN_DELAY: '1',
    EXIT_ON_PROCESS_ERROR: 'false',
    ENABLE_DEBUG_ROUTES: 'false',
    RUNNER_MAX_WORKERS: '1',
    RUNNER_RETRY_INTERVAL_MS: '15000',
    RUNNER_JOB_ACTIVE_DEADLINE_SECONDS: '3600',
    RUNNER_OLDER_JOB_WAIT_MS: '150000',
    RUNNER_STATION_CONSUMER_ENABLED: 'true',
    RUNNER_COMMAND_CONSUMER_ENABLED: 'true',
    RUNNER_BUDGET_CHECK_ENABLED: 'false',
    FORGE_API_URL: 'http://forge:3000',
    FORGE_API_TIMEOUT_MS: '5000',
  };

  const KAFKA: Values = {
    KAFKA_HOST: 'localhost:9092',
    KAFKA_ACKS: '1',
    KAFKA_BASE_GROUP_ID: 'forge-controller-test',
    KAFKA_SESSION_TIMEOUT: '30000',
    KAFKA_IDLE_HEARTBEAT_INTERVAL: '3000',
    KAFKA_STATION_REQUESTED_TOPIC: 'forge.station.requested',
    KAFKA_STATION_COMMANDS_TOPIC: 'forge.station.commands',
  };

  const K8S: Values = {
    K8S_NAMESPACE: 'grey-mother',
    K8S_IN_CLUSTER: 'false',
    K8S_MANAGED_BY_LABEL: 'runner-controller',
    K8S_LABEL_PREFIX: 'forge',
    K8S_JOB_TTL_AFTER_FINISHED_SECONDS: '3600',
    K8S_JOB_TEMPLATE_PATH: './local/worker-job-template.yaml',
    K8S_REQUEST_TIMEOUT_MS: '10000',
  };

  const POLL: Values = { RUN_QUEUE: 'poll', CONTROLLER_TOKEN: 'secret' };
  const DOCKER: Values = { ...POLL, RUNNER_BACKEND: 'docker' };

  // NOTE: a variable that is not given is unset, whatever the machine that runs the test has.
  function stub(values: Values): void {
    const names: string[] = [...KAFKA_KEYS, ...K8S_KEYS, ...MODE_KEYS];

    vi.resetModules();
    for (const name of names) vi.stubEnv(name, undefined);
    for (const [name, value] of Object.entries(values)) vi.stubEnv(name, value);
  }

  async function loadEnv(values: Values): Promise<Record<string, unknown>> {
    stub({ ...COMMON, ...values });

    const { env }: EnvModule = await vi.importActual('../../src/helpers/env');

    return env;
  }

  async function loadModes(values: Values): Promise<Record<string, unknown>> {
    stub(values);

    const { modes }: ModesModule = await vi.importActual('../../src/helpers/env.modes');

    return modes;
  }

  beforeEach(function () {
    report.mockClear();
    // NOTE: envalid reports and exits on a bad value; this makes the exit observable.
    vi.spyOn(process, 'exit').mockImplementation((code) => {
      throw new Error(`process.exit(${code})`);
    });
  });

  afterEach(function () {
    vi.unstubAllEnvs();
    vi.restoreAllMocks();
  });

  it('should default to Kafka and Kubernetes', async function () {
    const loaded: Record<string, unknown> = await loadModes({});

    expect({ ...loaded }).toEqual({
      RUN_QUEUE: 'kafka',
      RUNNER_BACKEND: 'kubernetes',
      RUN_POLL_INTERVAL_MS: 5000,
      CONTROLLER_TOKEN: '',
    });
  });

  it.each([
    { label: 'poll without any KAFKA_*', values: { ...K8S, ...POLL } },
    { label: 'docker without any KAFKA_* or K8S_*', values: DOCKER },
    {
      label: 'Kafka and Kubernetes with an empty token',
      values: { ...KAFKA, ...K8S, CONTROLLER_TOKEN: '' },
    },
  ])('should load $label', async function ({ values }) {
    const loaded: Record<string, unknown> = await loadEnv(values);

    expect(loaded).toMatchObject({ FORGE_API_URL: 'http://forge:3000' });
  });

  it.each(KAFKA_KEYS.map((name) => ({ name })))(
    'should stop without $name when Kafka is the queue',
    async function ({ name }) {
      const loading: Promise<unknown> = loadEnv({ ...KAFKA, ...K8S, [name]: undefined });

      await expect(loading).rejects.toThrow('process.exit(1)');
    },
  );

  it.each(K8S_KEYS.map((name) => ({ name })))(
    'should stop without $name when polling on Kubernetes',
    async function ({ name }) {
      const loading: Promise<unknown> = loadEnv({ ...K8S, ...POLL, [name]: undefined });

      await expect(loading).rejects.toThrow('process.exit(1)');
    },
  );

  it.each([
    { label: 'an unknown queue', values: { RUN_QUEUE: 'redis' } },
    { label: 'an unknown backend', values: { ...POLL, RUNNER_BACKEND: 'podman' } },
    { label: 'poll without a token', values: { RUN_QUEUE: 'poll' } },
    { label: 'poll with an empty token', values: { ...POLL, CONTROLLER_TOKEN: '' } },
    {
      label: 'docker with Kafka',
      values: { RUNNER_BACKEND: 'docker', CONTROLLER_TOKEN: 'secret' },
    },
    { label: 'an interval of 0', values: { ...POLL, RUN_POLL_INTERVAL_MS: '0' } },
    { label: 'an interval that is not whole', values: { ...POLL, RUN_POLL_INTERVAL_MS: '2.5' } },
    { label: 'an interval too long', values: { ...POLL, RUN_POLL_INTERVAL_MS: '2147483648' } },
  ])('should stop on $label', async function ({ values }) {
    const loading: Promise<unknown> = loadModes(values);

    await expect(loading).rejects.toThrow('process.exit(1)');
  });

  it('should say why docker needs polling', async function () {
    const loading: Promise<unknown> = loadModes({ RUNNER_BACKEND: 'docker' });

    await expect(loading).rejects.toThrow('process.exit(1)');
    expect(report).toHaveBeenCalledWith(
      expect.stringContaining('RUNNER_BACKEND=docker needs RUN_QUEUE=poll'),
    );
  });
});
