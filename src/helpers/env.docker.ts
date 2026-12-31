import { isPositive, nonEmptyStr, positiveInt } from './env.validators';
import { cleanEnv, makeValidator, str, BaseValidator } from 'envalid';
import { isGithubOrg } from '../integrations/k8s/k8s.template';
import { DockerRun } from './constants';
import { isAbsolute } from 'path';

// NOTE: without a tag, Docker would pull every tag of the image.
const taggedImage: BaseValidator<string> = makeValidator<string>((input: string): string => {
  if (!DockerRun.IMAGE_WITH_TAG.test(input))
    throw new Error(`Expected an image with its tag or digest, got "${input}"`);

  return input;
});

const absolutePath: BaseValidator<string> = makeValidator<string>((input: string): string => {
  if (!isAbsolute(input)) throw new Error(`Expected an absolute path, got "${input}"`);

  return input;
});

const namePrefix: BaseValidator<string> = makeValidator<string>((input: string): string => {
  if (!DockerRun.PREFIX_PATTERN.test(input))
    throw new Error(`Expected 1 to 31 lower-case letters, digits or dashes, got "${input}"`);

  return input;
});

const organizations: BaseValidator<string[]> = makeValidator<string[]>(
  (input: string): string[] => {
    const names: string[] = input.split(',').map((name) => name.trim().toLowerCase());
    const logins: string[] = names.filter(Boolean);
    const wrong: string | undefined = logins.find((login) => !isGithubOrg(login));

    if (wrong) throw new Error(`Expected GitHub logins, got "${wrong}"`);

    return logins;
  },
);

// NOTE: an agent must stop itself, and report, before the controller stops it.
function secondsBelow(deadlineSeconds: number): BaseValidator<number> {
  const validator: BaseValidator<number> = makeValidator<number>((input: string): number => {
    const seconds: number = Number(input);

    if (!Number.isInteger(seconds) || !isPositive(seconds) || seconds >= deadlineSeconds)
      throw new Error(
        `Expected whole seconds below RUNNER_JOB_ACTIVE_DEADLINE_SECONDS (${deadlineSeconds}), got "${input}"`,
      );

    return seconds;
  });

  return validator;
}

export interface DockerEnv {
  AGENT_IMAGE: string;
  DOCKER_NETWORK: string;
  DOCKER_FILES_DIR: string;
  DOCKER_GITHUB_ORGANIZATIONS: string[];
  DOCKER_PREFIX: string;
  DOCKER_SOCKET_PATH: string;
  AGENT_PREPARE_MEMORY_MB: number;
  AGENT_MEMORY_MB: number;
  AGENT_TIMEOUT: number;
  GITHUB_HOST: string;
  GITHUB_API_URL: string;
  GIT_AUTHOR_NAME: string;
  GIT_AUTHOR_EMAIL: string;
  LLM_API: string;
  LLM_BASE_URL: string;
  LLM_API_KEY: string;
  LLM_MODEL: string;
  LLM_MODEL_OPTIONS: string;
}

// NOTE: the default is given as input, since envalid does not check a default against the deadline.
function dockerInput(): NodeJS.ProcessEnv {
  const { AGENT_TIMEOUT = DockerRun.AGENT_TIMEOUT_DEFAULT }: NodeJS.ProcessEnv = process.env;

  return { ...process.env, AGENT_TIMEOUT };
}

// NOTE: read only with RUNNER_BACKEND=docker, so no other install needs these.
export function loadDockerEnv(deadlineSeconds: number): DockerEnv {
  const agentTimeout: BaseValidator<number> = secondsBelow(deadlineSeconds);

  const input: NodeJS.ProcessEnv = dockerInput();
  const docker: DockerEnv = cleanEnv(input, {
    AGENT_IMAGE: taggedImage(),
    DOCKER_NETWORK: nonEmptyStr(),
    DOCKER_FILES_DIR: absolutePath(),
    DOCKER_GITHUB_ORGANIZATIONS: organizations({ default: [] }),
    DOCKER_PREFIX: namePrefix({ default: 'forge' }),
    DOCKER_SOCKET_PATH: absolutePath({ default: '/var/run/docker.sock' }),
    AGENT_PREPARE_MEMORY_MB: positiveInt({ default: 1024 }),
    AGENT_MEMORY_MB: positiveInt({ default: 6144 }),
    AGENT_TIMEOUT: agentTimeout(),
    GITHUB_HOST: nonEmptyStr({ default: 'github.com' }),
    GITHUB_API_URL: str({ default: '' }),
    GIT_AUTHOR_NAME: nonEmptyStr({ default: 'grey-mother-agent' }),
    GIT_AUTHOR_EMAIL: nonEmptyStr({ default: 'grey-mother-agent@users.noreply.github.com' }),
    LLM_API: str({ choices: ['auto', 'openai', 'anthropic'], default: 'auto' }),
    LLM_BASE_URL: str({ default: '' }),
    // NOTE: a secret, so no log or error may print it.
    LLM_API_KEY: str({ default: '' }),
    LLM_MODEL: str({ default: '' }),
    LLM_MODEL_OPTIONS: str({ default: '' }),
  });

  return docker;
}
