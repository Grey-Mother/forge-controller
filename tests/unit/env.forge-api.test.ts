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
  K8S_NAMESPACE: 'grey-mother',
  K8S_IN_CLUSTER: 'false',
  K8S_MANAGED_BY_LABEL: 'runner-controller',
  K8S_LABEL_PREFIX: 'forge',
  K8S_JOB_TTL_AFTER_FINISHED_SECONDS: '3600',
  K8S_JOB_TEMPLATE_PATH: './local/worker-job-template.yaml',
  ENABLE_DEBUG_ROUTES: 'false',
  RUNNER_MAX_WORKERS: '10',
  RUNNER_RETRY_INTERVAL_MS: '15000',
  FORGE_API_URL: 'http://greymother-api',
  FORGE_API_TIMEOUT_MS: '5000',
  FORGE_API_TOKEN_PATH: '/var/run/secrets/greymother/token',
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
      FORGE_API_TOKEN_PATH: '/var/run/secrets/greymother/token',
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

  it('should fail fast when a retry plus a forge-api timeout outlasts the Kafka session', async function () {
    // The local values before this check: a 15 s sleep against a 9 s session.
    await expect(
      loadEnv({
        KAFKA_SESSION_TIMEOUT: '9000',
        RUNNER_RETRY_INTERVAL_MS: '15000',
        FORGE_API_TIMEOUT_MS: '5000',
      }),
    ).rejects.toThrow('process.exit(1)');
    await expect(
      loadEnv({
        KAFKA_SESSION_TIMEOUT: '20000',
        RUNNER_RETRY_INTERVAL_MS: '15000',
        FORGE_API_TIMEOUT_MS: '5000',
      }),
    ).rejects.toThrow('process.exit(1)');
    await expect(
      loadEnv({
        KAFKA_SESSION_TIMEOUT: '20001',
        RUNNER_RETRY_INTERVAL_MS: '15000',
        FORGE_API_TIMEOUT_MS: '5000',
      }),
    ).resolves.toMatchObject({ KAFKA_SESSION_TIMEOUT: 20001 });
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
    ['FORGE_API_TOKEN_PATH', undefined],
    ['FORGE_API_TOKEN_PATH', ''],
  ])('should fail fast when %s is %s', async function (key, value) {
    await expect(loadEnv({ [key]: value })).rejects.toThrow('process.exit(1)');
  });
});
