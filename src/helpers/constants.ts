import type { ContainerState } from '../integrations/docker/docker.types';
import type { RunPhase } from '../runner/runner.types';

export const Headers = {
  X_REQUEST_ID: 'x-request-id',
  IDEMPOTENCY_KEY: 'idempotency-key',
  X_USER_ID: 'x-user-id',
  AUTHORIZATION: 'authorization',
  CONTENT_TYPE: 'Content-Type',
};

export const ForgeApi = {
  // NOTE: GM-035's budget route; it takes X-Request-Id only, no X-User-Id.
  BUDGET_PATH: '/v1/budget',
  CONTROLLER_RUNS_PATH: '/v1/controller/runs',
  // NOTE: any other status counts as ended, so one forge adds later cannot hold a partition.
  OPEN_RUN_STATUSES: ['requested', 'running'],
} as const;

export const Common = {
  CUSTOM_METRICS: {
    PROCESSED_EVENTS_TOTAL_COUNTER: 'processed_events_total',
    EVENT_PROCESSING_DURATION_SECONDS_HISTOGRAM: 'event_processing_duration_seconds',
    CONSUMER_MESSAGE_SIZE_BYTES: 'consumer_message_size_bytes',
  },
  CLUSTER: {
    LOCAL: 'local',
  },
  INBOUND_REQUEST: 'Inbound Request',
  OUTBOUND_REQUEST: 'Outbound Request',
  EMPTY_STRING: '',
  OK: 'ok',
  FULFILLED: 'fulfilled',
  DEGRADED: 'degraded',
  HEALTHY: 'healthy',
  UNHEALTHY: 'unhealthy',
};

export const StationConsumers = {
  // NOTE: each is the end of a consumer group id, so a rename would skip the requests that wait.
  GATEWAY: 'station-requested',
  PLAN: 'station-requested-plan',
} as const;

export const CommandConsumer = {
  // NOTE: the end of a consumer group id, so a rename would skip the commands that wait.
  NAME: 'station-commands',
  // NOTE: before the Kubernetes client (5), which an in-flight command may still be using.
  SHUTDOWN_PRIORITY: 1,
} as const;

export const Commands = {
  STOP: 'stop',
  TYPE_MAX_LENGTH: 63,
  REASON_MAX_LENGTH: 200,
  ATTEMPT_MAX: 1000,
  // NOTE: exported at 0 from the start, so an alert on increase() sees the first one.
  OUTCOMES: [
    { type: 'stop', result: 'deleted' },
    { type: 'stop', result: 'not_found' },
    { type: 'stop', result: 'malformed' },
    { type: 'unknown', result: 'malformed' },
    { type: 'unknown', result: 'unknown_type' },
  ],
} as const;

export const OlderJobWait = {
  POLL_INTERVAL_MS: 2000,
} as const;

export const WorkerJob = {
  // NOTE: the job-name label Kubernetes puts on the pod caps the Job name at 63 characters.
  NAME_MAX_LENGTH: 63,
  NAME_HASH_LENGTH: 8,
  NAME_HASH_ALGORITHM: 'sha256',
  NAME_HASH_ENCODING: 'hex',
  NAME_SEPARATOR: '-',
  // NOTE: the room left for the readable part after '-' and the hash.
  NAME_PREFIX_MAX_LENGTH: 54,
  // NOTE: runs of characters a DNS-1123 label cannot hold become one '-'.
  NAME_INVALID_CHARS: /[^a-z0-9]+/g,
  NAME_EDGE_DASHES: /^-+|-+$/g,
  // NOTE: a run id and a ticket id are UUIDs (any case), so each is also a valid label value.
  UUID_PATTERN: /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i,
  RUN_CODE_PATTERN: /^[0-9a-f]{64}$/,
  RUN_CODE_RULE: '64 lower-case hex characters',
} as const;

// NOTE: Node fires a longer timer at once.
export const MAX_TIMER_MS: number = 2_147_483_647;

// NOTE: for a setting the chosen mode never reads; see env.ts.
export const UnusedEnv = {
  KAFKA: {
    HOST: { default: '' },
    ACKS: { default: 1 },
    BASE_GROUP_ID: { default: '' },
    SESSION_TIMEOUT: { default: 30_000 },
    IDLE_HEARTBEAT_INTERVAL: { default: 10_000 },
    STATION_REQUESTED_TOPIC: { default: '' },
    STATION_COMMANDS_TOPIC: { default: '' },
  },
  K8S: {
    NAMESPACE: { default: '' },
    IN_CLUSTER: { default: false },
    MANAGED_BY_LABEL: { default: '' },
    LABEL_PREFIX: { default: '' },
    JOB_TTL_AFTER_FINISHED_SECONDS: { default: 0 },
    JOB_TEMPLATE_PATH: { default: '' },
    REQUEST_TIMEOUT_MS: { default: 10_000 },
  },
};

export const RunQueue = {
  KAFKA: 'kafka',
  POLL: 'poll',
} as const;

export const RunnerBackend = {
  KUBERNETES: 'kubernetes',
  DOCKER: 'docker',
} as const;

export const RunPolling = {
  RUN_POLL_INTERVAL_MS_DEFAULT: 5000,
  // NOTE: longer lists would not fit in the query string of one request.
  MAX_SENT_RUNS: 100,
  // NOTE: before the backend (5), which a flow in progress may still be using.
  SHUTDOWN_PRIORITY: 1,
} as const;

export const Docker = {
  // NOTE: the version is in the path, so a daemon older than Docker 25 refuses every call clearly.
  BASE_URL: 'http://docker/v1.44',
  CALL_TIMEOUT_MS: 10_000,
  // NOTE: longer than the grace, so Docker can answer after it had to kill the container.
  STOP_TIMEOUT_MS: 45_000,
  STOP_GRACE_SECONDS: 30,
  PULL_TIMEOUT_MS: 900_000,
} as const;

// NOTE: each is the default of the variable with its name.
export const DockerDefaults = {
  DOCKER_PREFIX: 'forge',
  DOCKER_SOCKET_PATH: '/var/run/docker.sock',
  AGENT_PREPARE_MEMORY_MB: 1024,
  AGENT_MEMORY_MB: 6144,
  AGENT_TIMEOUT: '2700',
  GITHUB_HOST: 'github.com',
  GIT_AUTHOR_NAME: 'grey-mother-agent',
  GIT_AUTHOR_EMAIL: 'grey-mother-agent@users.noreply.github.com',
  LLM_API: 'auto',
};

export const LLM_APIS: string[] = ['auto', 'openai', 'anthropic'];

// NOTE: the names in DOCKER_FILES_DIR; they are the chart's Secret and ConfigMap names.
export const DockerFiles = {
  GITHUB_APP: 'github-app',
  CONTEXT: 'org-context',
  CONFIG: 'agent',
  ENV: 'agent-env',
  ENCODING: 'utf8',
  MISSING_CODE: 'ENOENT',
} as const;

export const DockerRun = {
  IMAGE_WITH_TAG: /(:[\w][\w.-]{0,127}|@sha256:[0-9a-f]{64})$/,
  PREFIX_PATTERN: /^[a-z0-9][a-z0-9-]{0,30}$/,
  // NOTE: the user of the agent image; the controller must be the same one to share files with it.
  USER_ID: 1000,
  USER: '1000:1000',
  ROOT_USER: '0:0',
  NO_NETWORK: 'none',
  ALL_CAPABILITIES: 'ALL',
  CHOWN_CAPABILITY: 'CHOWN',
  NO_NEW_PRIVILEGES: 'no-new-privileges',
  NO_RESTART: 'no',
  CHOWN_COMMAND: 'chown',
  BYTES_PER_MB: 1024 * 1024,
  LABELS: {
    OWNER: 'forge.owner',
    RUN_ID: 'forge.run-id',
    TICKET_ID: 'forge.ticket-id',
    ROLE: 'forge.role',
  },
  ROLES: { VOLUMES: 'volumes', PREPARE: 'prepare', AGENT: 'agent' },
  PREPARE_COMMAND: ['node', '/opt/agent/src/prepare.js'],
  AGENT_COMMAND: ['node', '/opt/agent/src/run.js'],
  TARGETS: {
    WORKSPACE: '/workspace',
    OUT: '/out',
    META: '/meta',
    GITHUB_TOKEN: '/secrets/github',
    GITHUB_APP: '/secrets/github-app',
    CONTEXT: '/context',
    CONFIG: '/config',
  },
  // NOTE: what `prepare` cannot work without; checked at startup.
  GITHUB_APP_FILES: ['app-id', 'private-key.pem', 'org'],
  MS_PER_SECOND: 1000,
  WATCH_INTERVAL_MS: 2000,
  // NOTE: after the poller (1), whose flow in progress may still be starting a run.
  SHUTDOWN_PRIORITY: 5,
} as const;

// NOTE: a Record, so a new state or phase does not compile until it is placed here.
export const ACTIVE_STATES: Record<ContainerState, boolean> = {
  created: false,
  running: true,
  paused: true,
  restarting: true,
  removing: false,
  exited: false,
  dead: false,
};

export const RUNNING_PHASES: Record<RunPhase, boolean> = {
  half_made: false,
  active: true,
  ready: true,
  overdue: true,
  finished: false,
};
