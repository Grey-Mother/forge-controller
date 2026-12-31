import { ContainerState, DockerContainer } from '../integrations/docker/docker.types';
import { ACTIVE_STATES, DockerRun, RUNNING_PHASES } from '../helpers/constants';
import { DockerRunState, RunPhase, WorkerFailure } from './runner.types';
import { ContainerRole } from './runner.types';

const { LABELS, ROLES }: typeof DockerRun = DockerRun;

export function isActive({ state }: DockerContainer): boolean {
  const { [state]: active }: Record<ContainerState, boolean> = ACTIVE_STATES;

  return active;
}

export function isRunning(phase: RunPhase): boolean {
  const { [phase]: running }: Record<RunPhase, boolean> = RUNNING_PHASES;

  return running;
}

function hasRole({ labels }: DockerContainer, role: ContainerRole): boolean {
  const matches: boolean = labels[LABELS.ROLE] === role;

  return matches;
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
  const deadline: number = createdMs + deadlineSeconds * DockerRun.MS_PER_SECOND;

  return deadline;
}

export function groupRuns(containers: DockerContainer[]): DockerRunState[] {
  const byRun: Map<string, DockerContainer[]> = Map.groupBy(
    containers,
    ({ labels }) => labels[LABELS.RUN_ID],
  );

  const runs: DockerRunState[] = [...byRun].map(([runId, own]) => {
    const prepare: DockerContainer | undefined = own.find((container) =>
      hasRole(container, ROLES.PREPARE),
    );

    const agent: DockerContainer | undefined = own.find((container) =>
      hasRole(container, ROLES.AGENT),
    );

    const ticketId: string = own[0].labels[LABELS.TICKET_ID];

    return { runId, ticketId, containers: own, prepare, agent };
  });

  return runs;
}

// NOTE: once the agent has started, `prepare` no longer matters: a `docker prune` may remove it.
function isHalfMade({ prepare, agent }: DockerRunState): boolean {
  if (!agent) return true;

  const halfMade: boolean = neverStarted(agent) && (!prepare || neverStarted(prepare));

  return halfMade;
}

// NOTE: from the containers alone, so a restarted controller sees the same phase.
export function phaseOf(run: DockerRunState, deadlineSeconds: number, nowMs: number): RunPhase {
  if (isHalfMade(run)) return 'half_made';

  const overdue: boolean = nowMs >= deadlineOf(run.agent!, deadlineSeconds);
  const activePhase: RunPhase = overdue ? 'overdue' : 'active';

  if (run.containers.some(isActive)) return activePhase;

  const last: DockerContainer = lastContainer(run);
  const waitsForAgent: boolean = neverStarted(run.agent!) && succeeded(last);
  const phase: RunPhase = waitsForAgent && !overdue ? 'ready' : 'finished';

  return phase;
}

// NOTE: the container a finished run ended in.
export function lastContainer({ prepare, agent }: DockerRunState): DockerContainer {
  const last: DockerContainer = neverStarted(agent!) ? prepare! : agent!;

  return last;
}

function endReason({ exitCode, oomKilled, labels }: DockerContainer): string {
  const memory: string = oomKilled ? ', out of memory' : '';
  const role: string = labels[LABELS.ROLE];
  const reason: string = `The ${role} container ended without reporting: exit code ${exitCode}${memory}`;

  return reason;
}

// NOTE: from Docker's state only, since forge shows the reason and env or logs may hold secrets.
export function failureOf(run: DockerRunState, deadlineSeconds: number): WorkerFailure {
  const { ticketId, agent }: DockerRunState = run;
  const last: DockerContainer = lastContainer(run);
  const agentSkipped: boolean = neverStarted(agent!) && succeeded(last);
  const late: boolean = last.finishedMs >= deadlineOf(agent!, deadlineSeconds);

  // NOTE: apart from a late run, so forge shows that Docker could not start the agent.
  if (agentSkipped)
    return {
      ticketId,
      reason: `The agent container was not started within the deadline of ${deadlineSeconds} seconds`,
    };

  if (late)
    return { ticketId, reason: `The run passed its deadline of ${deadlineSeconds} seconds` };

  const reason: string = endReason(last);

  return { ticketId, reason };
}
