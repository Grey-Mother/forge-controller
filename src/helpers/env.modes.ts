import { Common, RunnerBackend, RunPolling, RunQueue } from './constants';
import { cleanEnv, makeValidator, str, BaseValidator } from 'envalid';
import { nonEmptyStr, timerMs } from './env.validators';
import dotenv from 'dotenv';

// NOTE: here, since env.ts imports this file and both must read the values of .env.
dotenv.config({ path: `.env`, quiet: true });

function isPollQueue(queue: string | undefined): boolean {
  const poll: boolean = queue === RunQueue.POLL;

  return poll;
}

function isDockerBackend(backend: string): boolean {
  const docker: boolean = backend === RunnerBackend.DOCKER;

  return docker;
}

const POLL_REQUESTED: boolean = isPollQueue(process.env.RUN_QUEUE);

const runnerBackend: BaseValidator<string> = makeValidator<string>((input: string): string => {
  const backends: string[] = Object.values(RunnerBackend);

  if (!backends.includes(input))
    throw new Error(`Expected one of ${backends.join(', ')}, got "${input}"`);

  // NOTE: only forge's answer to a poll says which finished containers can be removed.
  if (isDockerBackend(input) && !POLL_REQUESTED)
    throw new Error('RUNNER_BACKEND=docker needs RUN_QUEUE=poll');

  return input;
});

interface Modes {
  RUN_QUEUE: string;
  RUNNER_BACKEND: string;
  RUN_POLL_INTERVAL_MS: number;
  CONTROLLER_TOKEN: string;
}

// NOTE: apart from env.ts, whose every variable the chart must set; these have defaults.
const modes: Modes = cleanEnv(process.env, {
  RUN_QUEUE: str({ choices: Object.values(RunQueue), default: RunQueue.KAFKA }),
  RUNNER_BACKEND: runnerBackend({ default: RunnerBackend.KUBERNETES }),
  RUN_POLL_INTERVAL_MS: timerMs({ default: RunPolling.RUN_POLL_INTERVAL_MS_DEFAULT }),
  // NOTE: a secret, so no log or error may print it.
  CONTROLLER_TOKEN: POLL_REQUESTED ? nonEmptyStr() : str({ default: Common.EMPTY_STRING }),
});

function isPolling(): boolean {
  const polling: boolean = isPollQueue(modes.RUN_QUEUE);

  return polling;
}

function isDocker(): boolean {
  const docker: boolean = isDockerBackend(modes.RUNNER_BACKEND);

  return docker;
}

export { modes, isPolling, isDocker };
