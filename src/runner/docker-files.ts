import { Common, DockerFiles, DockerRun } from '../helpers/constants';
import { access, constants, readFile, stat } from 'fs/promises';
import { StationRequested } from './station.message';
import { EnvValues, RunFiles } from './runner.types';
import { DockerEnv } from '../helpers/env.docker';
import { parse } from 'dotenv';
import { join } from 'path';
import { Stats } from 'fs';

function isMissing(err: unknown): boolean {
  const { code }: { code?: string } = Object(err);
  const missing: boolean = code === DockerFiles.MISSING_CODE;

  return missing;
}

function isAgentUser(userId: number | undefined): boolean {
  const same: boolean = userId === DockerRun.USER_ID;

  return same;
}

async function folderIfPresent(path: string): Promise<string | undefined> {
  try {
    const found: Stats = await stat(path);

    if (!found.isDirectory()) throw new Error(`'${path}' is not a folder`);

    return path;
  } catch (err) {
    if (isMissing(err)) return undefined;

    throw err;
  }
}

async function envIfPresent(path: string): Promise<EnvValues> {
  try {
    const text: string = await readFile(path, DockerFiles.ENCODING);
    const values: EnvValues = parse(text);

    return values;
  } catch (err) {
    if (isMissing(err)) return {};

    throw err;
  }
}

function githubAppFolders({ DOCKER_GITHUB_ORGANIZATIONS: logins }: DockerEnv): string[] {
  const folders: string[] = logins.length
    ? logins.map((login) => `${DockerFiles.GITHUB_APP}-${login}`)
    : [DockerFiles.GITHUB_APP];

  return folders;
}

// NOTE: never another organization's files: a run of one that is not listed fails instead.
function assertListed({ DOCKER_GITHUB_ORGANIZATIONS: logins }: DockerEnv, login: string): void {
  if (!logins.includes(login))
    throw new Error(`Organization '${login}' is not in DOCKER_GITHUB_ORGANIZATIONS`);
}

async function runFiles(folder: string, agentType: string, login?: string): Promise<RunFiles> {
  const ofOrganization: string = login ? `-${login}` : Common.EMPTY_STRING;
  const ofType: string = login ? `${agentType}.${login}` : agentType;
  const githubApp: string = join(folder, `${DockerFiles.GITHUB_APP}${ofOrganization}`);
  const contextPath: string = join(folder, `${DockerFiles.CONTEXT}${ofOrganization}`);
  const configPath: string = join(folder, `${DockerFiles.CONFIG}-${ofType}`);
  const everyRunPath: string = join(folder, DockerFiles.ENV);
  const organizationPath: string = join(folder, `${DockerFiles.ENV}${ofOrganization}`);
  const context: string | undefined = await folderIfPresent(contextPath);
  const config: string | undefined = await folderIfPresent(configPath);
  const everyRunEnv: EnvValues = await envIfPresent(everyRunPath);
  const organizationEnv: EnvValues = login ? await envIfPresent(organizationPath) : {};

  return {
    githubApp,
    organizationEnv,
    everyRunEnv,
    ...(context && { context }),
    ...(config && { config }),
  };
}

// NOTE: read for every run, so an edited file applies to the next one.
export async function readRunFiles(
  docker: DockerEnv,
  { agent_type: agentType, organization }: StationRequested,
): Promise<RunFiles> {
  const { DOCKER_FILES_DIR: folder, DOCKER_GITHUB_ORGANIZATIONS: logins }: DockerEnv = docker;

  if (!logins.length) {
    const only: RunFiles = await runFiles(folder, agentType);

    return only;
  }

  const login: string = organization.toLowerCase();

  assertListed(docker, login);

  const files: RunFiles = await runFiles(folder, agentType, login);

  return files;
}

// NOTE: as the agent's own user, a file the controller can read is one `prepare` can read too.
export async function verifyFiles(docker: DockerEnv): Promise<void> {
  const userId: number | undefined = process.getuid?.();

  if (!isAgentUser(userId))
    throw new Error(
      `With RUNNER_BACKEND=docker the controller must run as user ${DockerRun.USER_ID}, not ${userId}`,
    );

  const paths: string[] = githubAppFolders(docker).flatMap((folder) =>
    DockerRun.GITHUB_APP_FILES.map((file) => join(docker.DOCKER_FILES_DIR, folder, file)),
  );

  for (const path of paths) {
    try {
      await access(path, constants.R_OK);
    } catch (err) {
      throw new Error(`User ${DockerRun.USER_ID} cannot read '${path}'`, { cause: err });
    }
  }
}
