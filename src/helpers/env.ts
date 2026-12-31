import { cleanEnv, str, num, bool, url, makeValidator } from 'envalid';
import { nonEmptyStr, positiveInt, timerMs } from './env.validators';
import { isDocker, isPolling } from './env.modes';
import { UnusedEnv } from './constants';

// envalid's num() accepts floats; ports and timeouts must be whole numbers.
const int = makeValidator<number>((input: string): number => {
  const coerced = Number(input);
  if (!Number.isInteger(coerced)) throw new Error(`Expected an integer, got "${input}"`);
  return coerced;
});

// A label-key prefix must be a lower-case DNS subdomain (e.g. forge or forge.example.com).
const labelPrefix = makeValidator<string>((input: string): string => {
  if (
    input.length > 253 ||
    !/^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$/.test(input)
  )
    throw new Error(`Expected a lower-case DNS subdomain, got "${input}"`);
  return input;
});

// A label value: up to 63 alphanumerics, '-', '_' or '.', starting and ending alphanumeric.
// Required non-empty here: it is the managed-by selector the running-Job count depends on.
const labelValue = makeValidator<string>((input: string): string => {
  if (input.length > 63 || !/^[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?$/.test(input))
    throw new Error(`Expected a Kubernetes label value, got "${input}"`);
  return input;
});

const nonNegativeInt = makeValidator<number>((input: string): number => {
  const coerced = Number(input);
  if (!Number.isInteger(coerced) || coerced < 0)
    throw new Error(`Expected a non-negative integer, got "${input}"`);
  return coerced;
});

// NOTE: a fallback only for a setting the chosen mode never reads; otherwise it stays required.
function fallbacksWhen<T>(unused: boolean, values: T): Partial<T> {
  const fallbacks: Partial<T> = unused ? values : {};

  return fallbacks;
}

const polling: boolean = isPolling();
const docker: boolean = isDocker();
const kafka: Partial<typeof UnusedEnv.KAFKA> = fallbacksWhen(polling, UnusedEnv.KAFKA);
const k8s: Partial<typeof UnusedEnv.K8S> = fallbacksWhen(docker, UnusedEnv.K8S);

// NOTE: `env` takes its type from the validators; a bad or missing value stops the process at import.
const env = cleanEnv(process.env, {
  CLUSTER: str(),
  LOG_LEVEL: str(),
  APP_NAME: str(),
  PORT: int(),
  HTTP_TIMEOUT: num(),
  SERVER_KEEP_ALIVE_TIMEOUT: int(),
  SERVER_SHUTDOWN_TIMEOUT: int(),
  SERVER_SHUTDOWN_DELAY: int(),
  EXIT_ON_PROCESS_ERROR: bool(),
  KAFKA_HOST: str(kafka.HOST),
  KAFKA_ACKS: num(kafka.ACKS),
  KAFKA_BASE_GROUP_ID: str(kafka.BASE_GROUP_ID),
  KAFKA_SESSION_TIMEOUT: num(kafka.SESSION_TIMEOUT),
  KAFKA_IDLE_HEARTBEAT_INTERVAL: num(kafka.IDLE_HEARTBEAT_INTERVAL),
  KAFKA_STATION_REQUESTED_TOPIC: nonEmptyStr(kafka.STATION_REQUESTED_TOPIC),
  KAFKA_STATION_COMMANDS_TOPIC: nonEmptyStr(kafka.STATION_COMMANDS_TOPIC),
  K8S_NAMESPACE: str(k8s.NAMESPACE),
  K8S_IN_CLUSTER: bool(k8s.IN_CLUSTER),
  K8S_MANAGED_BY_LABEL: labelValue(k8s.MANAGED_BY_LABEL),
  K8S_LABEL_PREFIX: labelPrefix(k8s.LABEL_PREFIX),
  K8S_JOB_TTL_AFTER_FINISHED_SECONDS: nonNegativeInt(k8s.JOB_TTL_AFTER_FINISHED_SECONDS),
  K8S_JOB_TEMPLATE_PATH: str(k8s.JOB_TEMPLATE_PATH),
  K8S_REQUEST_TIMEOUT_MS: timerMs(k8s.REQUEST_TIMEOUT_MS),
  ENABLE_DEBUG_ROUTES: bool(),
  RUNNER_MAX_WORKERS: nonNegativeInt(), // 0 admits nothing (a pause)
  RUNNER_RETRY_INTERVAL_MS: timerMs(),
  RUNNER_JOB_ACTIVE_DEADLINE_SECONDS: positiveInt(),
  RUNNER_OLDER_JOB_WAIT_MS: timerMs(),
  // NOTE: off by default; turning the consumer on is a rollout decision.
  RUNNER_STATION_CONSUMER_ENABLED: bool(),
  RUNNER_COMMAND_CONSUMER_ENABLED: bool(),
  // NOTE: off until forge-api serves GET /v1/budget (GM-035); then the flow waits while it says no.
  RUNNER_BUDGET_CHECK_ENABLED: bool(),
  FORGE_API_URL: url(),
  FORGE_API_TIMEOUT_MS: timerMs(),
});

export { env };
