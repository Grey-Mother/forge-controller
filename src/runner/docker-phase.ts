import { ContainerState, DockerContainer } from '../integrations/docker/docker.types';
import { DockerRunState, RunPhase, WorkerFailure } from './runner.types';
import { DockerRun } from '../helpers/constants';

const ACTIVE_STATES: readonly ContainerState[] = ['running', 'paused', 'restarting'];
const ACTIVE_PHASES: readonly RunPhase[] = ['active', 'ready', 'overdue'];
const { LABELS, ROLES } = DockerRun;

export function isActive({ state }: DockerContainer): boolean {
  const active: boolean = ACTIVE_STATES.includes(state);

  return active;
}

export function isRunning(phase: RunPhase): boolean {
  const running: boolean = ACTIVE_PHASES.includes(phase);

  return running;
}

function neverStarted({ state }: DockerContainer): boolean {
  const never: boolean = state === 'created';

  return never;
}

function succeeded({ exitCode }: DockerContainer): boolean {
  const success: boolean = exitCode === 0;

  return success;
}

function deadlineOf({ createdMs }: DockerContainer, deadlineSeconds: number): number {
  const deadline: number = createdMs + deadlineSeconds * 1000;

  return deadline;
}

export function groupRuns(containers: DockerContainer[]): DockerRunState[] {
  const byRun: Map<string, DockerContainer[]> = Map.groupBy(
    containers,
    ({ labels }) => labels[LABELS.RUN_ID],
  );

  const runs: DockerRunState[] = [...byRun].map(([runId, own]) => {
    const prepare: DockerContainer | undefined = own.find(
      ({ labels }) => labels[LABELS.ROLE] === ROLES.PREPARE,
    );

    const agent: DockerContainer | undefined = own.find(
      ({ labels }) => labels[LABELS.ROLE] === ROLES.AGENT,
    );

    const ticketId: string = own[0].labels[LABELS.TICKET_ID];

    return { runId, ticketId, containers: own, prepare, agent };
  });

  return runs;
}

/**
 * Where a run is, from its containers alone, so a restarted controller sees the same. The age
 * counts from the agent's creation. The agent is created before `prepare` starts, so a run without
 * a started `prepare` was cut off while it was made.
 */
export function phaseOf(
  { prepare, agent }: DockerRunState,
  deadlineSeconds: number,
  nowMs: number,
): RunPhase {
  if (!prepare || !agent || neverStarted(prepare)) return 'half_made';

  const overdue: boolean = nowMs >= deadlineOf(agent, deadlineSeconds);

  if (isActive(prepare) || isActive(agent)) return overdue ? 'overdue' : 'active';

  const waitsForAgent: boolean = neverStarted(agent) && succeeded(prepare);

  if (waitsForAgent && !overdue) return 'ready';

  return 'finished';
}

// NOTE: the container a finished run ended in.
export function lastContainer({ prepare, agent }: DockerRunState): DockerContainer {
  const last: DockerContainer = neverStarted(agent!) ? prepare! : agent!;

  return last;
}

/** Why a finished run counts as failed when forge still has it open; from Docker's state only. */
export function failureOf(run: DockerRunState, deadlineSeconds: number): WorkerFailure {
  const { ticketId, agent }: DockerRunState = run;
  const last: DockerContainer = lastContainer(run);
  const { exitCode, oomKilled, labels, finishedMs }: DockerContainer = last;
  const agentSkipped: boolean = neverStarted(agent!) && succeeded(last);
  const late: boolean = finishedMs >= deadlineOf(agent!, deadlineSeconds);

  if (agentSkipped || late)
    return { ticketId, reason: `The run passed its deadline of ${deadlineSeconds} seconds` };

  const memory: string = oomKilled ? ', out of memory' : '';
  const role: string = labels[LABELS.ROLE];
  const reason: string = `The ${role} container ended without reporting: exit code ${exitCode}${memory}`;

  return { ticketId, reason };
}
