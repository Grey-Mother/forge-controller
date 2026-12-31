import { Common, DockerDefaults, DockerRun, LLM_APIS } from './constants';
import { isPositive, nonEmptyStr, positiveInt } from './env.validators';
import { cleanEnv, makeValidator, str, BaseValidator } from 'envalid';
import { isGithubOrg } from '../integrations/k8s/k8s.template';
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
  const { AGENT_TIMEOUT = DockerDefaults.AGENT_TIMEOUT }: NodeJS.ProcessEnv = process.env;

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
    DOCKER_PREFIX: namePrefix({ default: DockerDefaults.DOCKER_PREFIX }),
    DOCKER_SOCKET_PATH: absolutePath({ default: DockerDefaults.DOCKER_SOCKET_PATH }),
    AGENT_PREPARE_MEMORY_MB: positiveInt({ default: DockerDefaults.AGENT_PREPARE_MEMORY_MB }),
    AGENT_MEMORY_MB: positiveInt({ default: DockerDefaults.AGENT_MEMORY_MB }),
    AGENT_TIMEOUT: agentTimeout(),
    GITHUB_HOST: nonEmptyStr({ default: DockerDefaults.GITHUB_HOST }),
    GITHUB_API_URL: str({ default: Common.EMPTY_STRING }),
    GIT_AUTHOR_NAME: nonEmptyStr({ default: DockerDefaults.GIT_AUTHOR_NAME }),
    GIT_AUTHOR_EMAIL: nonEmptyStr({ default: DockerDefaults.GIT_AUTHOR_EMAIL }),
    LLM_API: str({ choices: LLM_APIS, default: DockerDefaults.LLM_API }),
    LLM_BASE_URL: str({ default: Common.EMPTY_STRING }),
    // NOTE: a secret, so no log or error may print it.
    LLM_API_KEY: str({ default: Common.EMPTY_STRING }),
    LLM_MODEL: str({ default: Common.EMPTY_STRING }),
    LLM_MODEL_OPTIONS: str({ default: Common.EMPTY_STRING }),
  });

  return docker;
}
