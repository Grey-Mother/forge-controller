export const Headers = {
  X_LUDEO_REQUEST_ID: 'x-ludeo-request-id',
  IDEMPOTENCY_KEY: 'idempotency-key',
  X_LUDEO_USER_ID: 'x-ludeo-user-id',
  CONTENT_TYPE: 'Content-Type',
};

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
