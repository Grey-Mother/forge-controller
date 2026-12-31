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
  // NOTE: a run id is a UUID (any case), so it is also a valid label value.
  RUN_ID_PATTERN: /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i,
  RUN_CODE_PATTERN: /^[0-9a-f]{64}$/,
  RUN_CODE_RULE: '64 lower-case hex characters',
} as const;

export const RunQueue = {
  KAFKA: 'kafka',
  POLL: 'poll',
} as const;

export const RunnerBackend = {
  KUBERNETES: 'kubernetes',
  DOCKER: 'docker',
} as const;

export const RunPolling = {
  // NOTE: longer lists would not fit in the query string of one request.
  MAX_SENT_RUNS: 100,
  // NOTE: before the backend (5), which a flow in progress may still be using.
  SHUTDOWN_PRIORITY: 1,
} as const;
