import { vi } from 'vitest';

// env.ts loads .env through dotenv; keep it out so only the values below count.
vi.mock('dotenv', () => ({ default: { config: vi.fn() } }));

const valid: Record<string, string> = {
  CLUSTER: 'local',
  LOG_LEVEL: 'info',
  APP_NAME: 'forge-controller',
  PORT: '4500',
  HTTP_TIMEOUT: '30000',
  SERVER_KEEP_ALIVE_TIMEOUT: '60000',
  SERVER_SHUTDOWN_TIMEOUT: '1',
  SERVER_SHUTDOWN_DELAY: '1',
  EXIT_ON_PROCESS_ERROR: 'false',
  KAFKA_HOST: 'localhost:9092',
  KAFKA_ACKS: '1',
  KAFKA_BASE_GROUP_ID: 'forge-controller-test',
  KAFKA_SESSION_TIMEOUT: '30000',
  KAFKA_IDLE_HEARTBEAT_INTERVAL: '3000',
  KAFKA_STATION_REQUESTED_TOPIC: 'forge.station.requested',
  KAFKA_STATION_COMMANDS_TOPIC: 'forge.station.commands',
  K8S_NAMESPACE: 'grey-mother',
  K8S_IN_CLUSTER: 'false',
  K8S_MANAGED_BY_LABEL: 'runner-controller',
  K8S_LABEL_PREFIX: 'forge',
  K8S_JOB_TTL_AFTER_FINISHED_SECONDS: '3600',
  K8S_JOB_TEMPLATE_PATH: './local/worker-job-template.yaml',
  K8S_REQUEST_TIMEOUT_MS: '10000',
  ENABLE_DEBUG_ROUTES: 'false',
  RUNNER_MAX_WORKERS: '10',
  RUNNER_RETRY_INTERVAL_MS: '15000',
  RUNNER_JOB_ACTIVE_DEADLINE_SECONDS: '3600',
  RUNNER_OLDER_JOB_WAIT_MS: '150000',
  RUNNER_STATION_CONSUMER_ENABLED: 'false',
  RUNNER_COMMAND_CONSUMER_ENABLED: 'true',
  RUNNER_BUDGET_CHECK_ENABLED: 'false',
  FORGE_API_URL: 'http://greymother-api',
  FORGE_API_TIMEOUT_MS: '5000',
};

async function loadEnv(overrides: Record<string, string | undefined>): Promise<unknown> {
  vi.resetModules();
  for (const [key, value] of Object.entries({ ...valid, ...overrides })) vi.stubEnv(key, value);

  return (await vi.importActual<{ env: unknown }>('../../src/helpers/env')).env;
}

describe('env: forge-api settings', function () {
  beforeEach(function () {
    // envalid reports and exits on a bad value; make the exit observable instead.
    vi.spyOn(process, 'exit').mockImplementation((code) => {
      throw new Error(`process.exit(${code})`);
    });
    vi.spyOn(console, 'error').mockImplementation(() => {});
  });

  afterEach(function () {
    vi.unstubAllEnvs();
    vi.restoreAllMocks();
  });

  it('should load valid values', async function () {
    await expect(loadEnv({})).resolves.toMatchObject({
      FORGE_API_URL: 'http://greymother-api',
      FORGE_API_TIMEOUT_MS: 5000,
    });
  });

  it('should accept the largest timer and a max_workers of 0', async function () {
    await expect(
      loadEnv({
        FORGE_API_TIMEOUT_MS: '2147483647',
        RUNNER_RETRY_INTERVAL_MS: '1',
        KAFKA_SESSION_TIMEOUT: '3000000000',
        RUNNER_MAX_WORKERS: '0',
      }),
    ).resolves.toMatchObject({ FORGE_API_TIMEOUT_MS: 2147483647, RUNNER_MAX_WORKERS: 0 });
  });

  it('should accept a retry_interval longer than the Kafka session (held messages heartbeat on a timer)', async function () {
    await expect(
      loadEnv({
        KAFKA_SESSION_TIMEOUT: '9000',
        RUNNER_RETRY_INTERVAL_MS: '15000',
        FORGE_API_TIMEOUT_MS: '5000',
      }),
    ).resolves.toMatchObject({ KAFKA_SESSION_TIMEOUT: 9000, RUNNER_RETRY_INTERVAL_MS: 15000 });
  });

  it.each([
    ['FORGE_API_URL', undefined],
    ['FORGE_API_URL', 'not a url'],
    ['FORGE_API_TIMEOUT_MS', undefined],
    ['FORGE_API_TIMEOUT_MS', '0'],
    ['FORGE_API_TIMEOUT_MS', '2.5'],
    ['FORGE_API_TIMEOUT_MS', '2147483648'],
    ['RUNNER_RETRY_INTERVAL_MS', '0'],
    ['RUNNER_RETRY_INTERVAL_MS', '-1'],
    ['RUNNER_RETRY_INTERVAL_MS', '2147483648'],
    ['RUNNER_MAX_WORKERS', '-1'],
    ['KAFKA_STATION_REQUESTED_TOPIC', undefined],
    ['KAFKA_STATION_REQUESTED_TOPIC', ''],
    ['KAFKA_STATION_COMMANDS_TOPIC', undefined],
    ['KAFKA_STATION_COMMANDS_TOPIC', ''],
  ])('should fail fast when %s is %s', async function (key, value) {
    await expect(loadEnv({ [key]: value })).rejects.toThrow('process.exit(1)');
  });

  describe('K8S_REQUEST_TIMEOUT_MS', function () {
    it('should accept a timeout in ms', async function () {
      await expect(loadEnv({ K8S_REQUEST_TIMEOUT_MS: '10000' })).resolves.toMatchObject({
        K8S_REQUEST_TIMEOUT_MS: 10000,
      });
    });

    it.each([
      { label: 'missing', value: undefined },
      { label: '0', value: '0' },
      { label: 'not an integer', value: '2.5' },
      { label: 'longer than a timer can wait', value: '2147483648' },
    ])('should fail fast when it is $label', async function ({ value }) {
      await expect(loadEnv({ K8S_REQUEST_TIMEOUT_MS: value })).rejects.toThrow('process.exit(1)');
    });
  });

  describe('RUNNER_OLDER_JOB_WAIT_MS', function () {
    it('should accept a wait in ms', async function () {
      const loaded: unknown = await loadEnv({ RUNNER_OLDER_JOB_WAIT_MS: '150000' });

      expect(loaded).toMatchObject({ RUNNER_OLDER_JOB_WAIT_MS: 150000 });
    });

    it.each([
      { label: 'missing', value: undefined },
      { label: '0', value: '0' },
      { label: 'not an integer', value: '2.5' },
      { label: 'longer than a timer can wait', value: '2147483648' },
    ])('should fail fast when it is $label', async function ({ value }) {
      const loading: Promise<unknown> = loadEnv({ RUNNER_OLDER_JOB_WAIT_MS: value });

      await expect(loading).rejects.toThrow('process.exit(1)');
    });
  });

  describe('RUNNER_BUDGET_CHECK_ENABLED', function () {
    it.each([
      { value: 'true', expected: true },
      { value: 'false', expected: false },
    ])('should accept $value', async function ({ value, expected }) {
      await expect(loadEnv({ RUNNER_BUDGET_CHECK_ENABLED: value })).resolves.toMatchObject({
        RUNNER_BUDGET_CHECK_ENABLED: expected,
      });
    });

    it.each([
      { label: 'missing', value: undefined },
      { label: 'not a boolean', value: 'maybe' },
    ])('should fail fast when it is $label', async function ({ value }) {
      await expect(loadEnv({ RUNNER_BUDGET_CHECK_ENABLED: value })).rejects.toThrow(
        'process.exit(1)',
      );
    });
  });

  describe('RUNNER_COMMAND_CONSUMER_ENABLED', function () {
    it.each([
      { value: 'true', expected: true },
      { value: 'false', expected: false },
    ])('should accept $value', async function ({ value, expected }) {
      const loaded: unknown = await loadEnv({ RUNNER_COMMAND_CONSUMER_ENABLED: value });

      expect(loaded).toMatchObject({ RUNNER_COMMAND_CONSUMER_ENABLED: expected });
    });

    it.each([
      { label: 'missing', value: undefined },
      { label: 'not a boolean', value: 'maybe' },
    ])('should fail fast when it is $label', async function ({ value }) {
      const loading: Promise<unknown> = loadEnv({ RUNNER_COMMAND_CONSUMER_ENABLED: value });

      await expect(loading).rejects.toThrow('process.exit(1)');
    });
  });

  describe('RUNNER_JOB_ACTIVE_DEADLINE_SECONDS', function () {
    it.each([
      { value: '1', expected: 1 },
      { value: '3600', expected: 3600 },
    ])('should accept $value', async function ({ value, expected }) {
      await expect(loadEnv({ RUNNER_JOB_ACTIVE_DEADLINE_SECONDS: value })).resolves.toMatchObject({
        RUNNER_JOB_ACTIVE_DEADLINE_SECONDS: expected,
      });
    });

    it.each([
      { label: 'missing', value: undefined },
      { label: '0', value: '0' },
      { label: 'negative', value: '-1' },
      { label: 'not an integer', value: '1.5' },
    ])('should fail fast when it is $label', async function ({ value }) {
      await expect(loadEnv({ RUNNER_JOB_ACTIVE_DEADLINE_SECONDS: value })).rejects.toThrow(
        'process.exit(1)',
      );
    });
  });
});
