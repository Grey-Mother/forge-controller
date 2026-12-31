import type { ContainerBody, DockerContainer } from '../integrations/docker/docker.types';
import type { ForgeApiClient } from '../integrations/forge-api/forge-api.client';
import type { StationParseFailure, StationRequested } from './station.message';
import type { Labels, Mount } from '../integrations/docker/docker.types';
import type { JobsRepository } from '../integrations/k8s/k8s.jobs';
import type { TicketCheck, TicketRequest } from './ticket-check';
import type { K8sRouterDeps } from '../servers/k8s/k8s.routes';
import type { Client } from '../helpers/graceful-shutdown';
import type { MalformedReason } from './station.message';
import type { DockerEnv } from '../helpers/env.docker';
import type { StationFlow } from './station.consumer';
import type { BudgetCheck } from './budget-check';
import type { JobCreator } from './job-creator';
import type { CapacityGate } from './capacity';
import type { OlderJobs } from './older-jobs';
import type { RunCheck } from './run-check';
import type { Sleep } from './sleep';

// NOTE: the same run always maps to the same Job name.
export interface StationJobRequest {
  // NOTE: the message's run_id, so the Job can be traced back to its run.
  runId: string;
  ticket: string;
  station: string;
  attempt: number;
}

export interface StationJobResult {
  name: string;
  created: boolean;
}

export interface JobCreatorConfig {
  ttlSecondsAfterFinished: number;
  // NOTE: a pod that never starts (bad image, missing Secret) fails after this instead of holding a slot.
  activeDeadlineSeconds: number;
  // NOTE: the model for a run, since a station request names none: the template's default, read per Job.
  defaultModel: () => string;
}

export interface OlderJobsConfig {
  maxWaitMs: number;
}

export type OlderJobsOutcome = 'gone' | 'timeout' | 'aborted' | 'failed';

export interface CommandConsumerOptions {
  topic: string;
  jobs: Pick<JobsRepository, 'deleteRunning'>;
}

export interface RunRequest extends TicketRequest {
  runId: string;
}

export interface StationFlowDeps {
  ticketCheck: Pick<TicketCheck, 'waitForTicket'>;
  // NOTE: absent while RUNNER_BUDGET_CHECK_ENABLED is false, so the flow skips the budget check.
  budgetCheck?: Pick<BudgetCheck, 'isAllowed'>;
  capacity: Pick<CapacityGate, 'waitForCapacity'>;
  runCheck: Pick<RunCheck, 'isOpen'>;
  olderJobs: Pick<OlderJobs, 'clear'>;
  jobCreator: Pick<JobCreator, 'createForStation'>;
  jobs: Pick<JobsRepository, 'deleteRunning'>;
  // NOTE: the wait before the ticket and the budget are checked again after the budget said no.
  retryIntervalMs: number;
  sleepFn?: Sleep;
}

export interface StationConsumerRole {
  name: string;
  takes: (message: StationRequested) => boolean;
  // NOTE: every group reads every message, so only one may count a malformed one.
  reportsMalformed: boolean;
}

export type StationConsumer = { run(): Promise<void> } & Client;

export type JsonParseResult = { success: true; json: unknown } | StationParseFailure;

// NOTE: a `stop` on the commands topic; every field but run_id is only logged.
export interface StopCommand {
  run_id: string;
  ticket_id?: string;
  ticket_key?: string;
  station?: string;
  attempt?: number;
  reason?: string;
}

// NOTE: a metric label, so a type forge added later is only ever `unknown`.
export type CommandType = 'stop' | 'unknown';

export type CommandResult = 'deleted' | 'not_found' | 'malformed' | 'unknown_type';

export type CommandLabels = { type: CommandType; result: CommandResult };

export interface MessageLog {
  topic: string;
  partition: number;
  offset: string;
}

export interface MalformedCommand {
  kind: 'malformed';
  type: CommandType;
  reason: MalformedReason;
  detail: string;
}

export type CommandParseResult =
  { kind: 'stop'; data: StopCommand } | { kind: 'unknown_type'; type: string } | MalformedCommand;

export interface StationJobLog {
  job: string;
  created: boolean;
  runId: string;
  ticketId: string;
  ticket: string;
  station: string;
  attempt: number;
  requestId: string;
}

// NOTE: why a finished run is reported as failed; it never holds env values or log lines.
export interface WorkerFailure {
  ticketId: string;
  reason: string;
}

export interface WorkerRun {
  runId: string;
  running: boolean;
  // NOTE: only for a finished run, and only from a backend whose runs the controller reports.
  failure?: WorkerFailure;
}

export interface PolledWorkers extends Pick<JobsRepository, 'deleteRunning' | 'listRuns'> {
  // NOTE: only for a backend whose start can take minutes, so a shutdown does not wait for it.
  stopStarts?(): void;
}

export interface RunPollerOptions {
  workers: PolledWorkers;
  forgeApi: Pick<ForgeApiClient, 'getControllerRuns' | 'reportRunFailed'>;
  flow: StationFlow;
  token: string;
  intervalMs: number;
  sleepFn?: Sleep;
}

// NOTE: what the queue needs from Kubernetes or Docker, so neither queue knows which one runs.
export interface WorkerBackend {
  jobs: PolledWorkers & Pick<JobsRepository, 'countRunning'>;
  jobCreator: StationFlowDeps['jobCreator'];
  olderJobs: StationFlowDeps['olderJobs'];
  capacity: CapacityGate;
  // NOTE: the /v1/k8s debug routes' dependencies; Docker has none.
  debug?: K8sRouterDeps;
}

export type BackendCreator = (clients: Client[]) => Promise<WorkerBackend>;

export type QueueStarter = (clients: Client[], backend: WorkerBackend) => Promise<void>;

export type EnvValues = Record<string, string>;

export type UnlabelledBody = Omit<ContainerBody, 'Labels'>;

export type VolumeNames = Record<'workspace' | 'out' | 'meta' | 'githubToken', string>;

// NOTE: what `prepare` and `agent` differ in.
export interface AgentContainer {
  command: readonly string[];
  memoryMb: number;
  env: EnvValues;
  mounts: Mount[];
}

// NOTE: what the operator's files give one run: host paths to mount, and extra env for the agent.
export interface RunFiles {
  githubApp: string;
  context?: string;
  config?: string;
  organizationEnv: EnvValues;
  everyRunEnv: EnvValues;
}

export interface DockerSettings {
  docker: DockerEnv;
  forgeApiUrl: string;
  deadlineSeconds: number;
  maxWorkers: number;
}

export type ContainerRole = 'volumes' | 'prepare' | 'agent';

export interface ContainerSpec {
  name: string;
  body: ContainerBody;
}

export interface RunSpec {
  runId: string;
  labels: Labels;
  volumes: string[];
  containers: Record<ContainerRole, ContainerSpec>;
}

// NOTE: the containers Docker has for one run; either may be missing after a crash.
export interface DockerRunState {
  runId: string;
  ticketId: string;
  containers: DockerContainer[];
  prepare?: DockerContainer;
  agent?: DockerContainer;
}

export type RunPhase = 'half_made' | 'active' | 'ready' | 'overdue' | 'finished';
