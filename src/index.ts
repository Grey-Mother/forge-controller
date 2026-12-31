import { register, closeClients, Client } from './helpers/graceful-shutdown';
import { createApplication } from './app';
import { K8sClient } from './integrations/k8s/k8s.client';
import { JobsRepository } from './integrations/k8s/k8s.jobs';
import { PodsRepository } from './integrations/k8s/k8s.pods';
import { loadJobTemplate, readDefaultModel } from './integrations/k8s/k8s.template';
import { CapacityGate } from './runner/capacity';
import { ForgeApiClient } from './integrations/forge-api/forge-api.client';
import { TicketCheck, TicketCheckConfig } from './runner/ticket-check';
import { BudgetCheck, budgetCheckFor } from './runner/budget-check';
import { createStationFlow } from './runner/station.flow';
import { createStationConsumer, GATEWAY_ROLE } from './runner/station.consumer';
import { StationConsumerRole, StationConsumer } from './runner/runner.types';
import { JobCreatorConfig, StationFlowDeps } from './runner/runner.types';
import { StationFlow, PLAN_ROLE } from './runner/station.consumer';
import { createCommandConsumer } from './runner/command.consumer';
import { OlderJobsConfig } from './runner/runner.types';
import { JobCreator } from './runner/job-creator';
import { OlderJobs } from './runner/older-jobs';
import { RunCheck } from './runner/run-check';
import { logger } from './helpers/logger';
import { exit } from './helpers/utils';
import { env } from './helpers/env';
import http, { Server } from 'http';

function jobCreatorConfig(): JobCreatorConfig {
  const config: JobCreatorConfig = {
    ttlSecondsAfterFinished: env.K8S_JOB_TTL_AFTER_FINISHED_SECONDS,
    activeDeadlineSeconds: env.RUNNER_JOB_ACTIVE_DEADLINE_SECONDS,
    defaultModel: () => readDefaultModel(env.K8S_JOB_TEMPLATE_PATH),
  };

  return config;
}

function createForgeApi(): ForgeApiClient {
  const forgeApi: ForgeApiClient = new ForgeApiClient({
    baseUrl: env.FORGE_API_URL,
    timeoutMs: env.FORGE_API_TIMEOUT_MS,
  });

  return forgeApi;
}

// NOTE: the station flow's collaborators, built only when the consumer is on.
function createFlow(jobs: JobsRepository, capacity: CapacityGate): StationFlow {
  const forgeApi: ForgeApiClient = createForgeApi();
  const retry: TicketCheckConfig = { retryIntervalMs: env.RUNNER_RETRY_INTERVAL_MS };
  const ticketCheck: TicketCheck = new TicketCheck(forgeApi, retry);
  const budgetCheck: BudgetCheck | undefined = budgetCheckFor(
    env.RUNNER_BUDGET_CHECK_ENABLED,
    forgeApi,
  );

  const runCheck: RunCheck = new RunCheck(forgeApi, retry);
  const wait: OlderJobsConfig = { maxWaitMs: env.RUNNER_OLDER_JOB_WAIT_MS };
  const olderJobs: OlderJobs = new OlderJobs(jobs, wait);
  const config: JobCreatorConfig = jobCreatorConfig();
  const jobCreator: JobCreator = new JobCreator(jobs, config);
  const deps: StationFlowDeps = {
    ticketCheck,
    capacity,
    runCheck,
    olderJobs,
    jobCreator,
    jobs,
    retryIntervalMs: env.RUNNER_RETRY_INTERVAL_MS,
    ...(budgetCheck && { budgetCheck }),
  };

  const flow: StationFlow = createStationFlow(deps);

  return flow;
}

async function startCommandConsumer(clients: Client[], jobs: JobsRepository): Promise<void> {
  if (!env.RUNNER_COMMAND_CONSUMER_ENABLED) {
    logger.info('Station command consumer disabled (RUNNER_COMMAND_CONSUMER_ENABLED=false)');

    return;
  }

  const topic: string = env.KAFKA_STATION_COMMANDS_TOPIC;
  const consumer: StationConsumer = createCommandConsumer({ topic, jobs });

  // NOTE: registered before it connects, so a shutdown during startup still disconnects it.
  clients.push(consumer);

  await consumer.run();
}

async function startStationConsumers(clients: Client[], flow: StationFlow): Promise<void> {
  const roles: StationConsumerRole[] = [GATEWAY_ROLE, PLAN_ROLE];
  const consumers: StationConsumer[] = roles.map((role: StationConsumerRole): StationConsumer => {
    const consumer: StationConsumer = createStationConsumer({
      topic: env.KAFKA_STATION_REQUESTED_TOPIC,
      flow,
      heartbeatIntervalMs: env.KAFKA_IDLE_HEARTBEAT_INTERVAL,
      sessionTimeoutMs: env.KAFKA_SESSION_TIMEOUT,
      role,
    });

    return consumer;
  });

  // NOTE: registered before either connects, so a shutdown during startup still disconnects both.
  clients.push(...consumers);

  for (const consumer of consumers) await consumer.run();
}

async function startServer(clients: Client[]): Promise<void> {
  // Fail fast on a missing or invalid template, or one with a placeholder nothing can fill;
  // JobsRepository reads it again for every Job.
  loadJobTemplate(env.K8S_JOB_TEMPLATE_PATH);

  K8sClient.init();
  clients.push(K8sClient);
  // Checked once here only; /health does not call the Kubernetes API.
  await K8sClient.verifyAccess();

  const jobs: JobsRepository = new JobsRepository(
    K8sClient.getBatchApi(),
    env.K8S_NAMESPACE,
    env.K8S_MANAGED_BY_LABEL,
    env.K8S_LABEL_PREFIX,
    env.K8S_REQUEST_TIMEOUT_MS,
    (values) => loadJobTemplate(env.K8S_JOB_TEMPLATE_PATH, values),
  );

  const pods: PodsRepository = new PodsRepository(K8sClient.getCoreApi(), env.K8S_NAMESPACE);

  const capacity: CapacityGate = new CapacityGate(jobs, {
    maxWorkers: env.RUNNER_MAX_WORKERS,
    retryIntervalMs: env.RUNNER_RETRY_INTERVAL_MS,
  });

  const app = await createApplication({
    jobs,
    pods,
    capacity,
    jobTtlSeconds: env.K8S_JOB_TTL_AFTER_FINISHED_SECONDS,
    defaultModel: () => readDefaultModel(env.K8S_JOB_TEMPLATE_PATH),
  });
  const server: Server = http.createServer();
  const callback = app.callback();

  server.keepAliveTimeout = env.SERVER_KEEP_ALIVE_TIMEOUT;
  // Koa's callback resolves a promise per request; the 'request' listener is void, so fire-and-forget.
  server.on('request', (req, res): void => {
    void callback(req, res);
  });

  register({
    server,
    clients,
    events: ['SIGINT', 'SIGTERM'],
    shutdownDelay: env.SERVER_SHUTDOWN_DELAY,
    forceShutdownTimeout: env.SERVER_SHUTDOWN_TIMEOUT,
  });

  // Wait for the bind: a taken port then fails startup (logged, exit 1) instead of reaching the
  // uncaughtException handler, which keeps a process with no server alive.
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(env.PORT, () => {
      server.off('error', reject);
      resolve();
    });
  });

  logger.info(`Server listening on port: ${env.PORT}`);

  await startCommandConsumer(clients, jobs);

  if (!env.RUNNER_STATION_CONSUMER_ENABLED) {
    logger.info('station.requested consumer disabled (RUNNER_STATION_CONSUMER_ENABLED=false)');

    return;
  }

  const flow: StationFlow = createFlow(jobs, capacity);

  await startStationConsumers(clients, flow);
}

void (async function run(): Promise<void> {
  // Add clients here. Each must implement close() for graceful-shutdown.
  const clients: Client[] = [];

  try {
    logger.info('Starting server...');

    await startServer(clients);
  } catch (err) {
    logger.error({ err }, `An error occurred during server initialization...`);

    await closeClients(clients);

    exit(1);
  }
})();
