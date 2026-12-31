import { ContainerRole, ContainerSpec, DockerSettings } from './runner.types';
import { AgentContainer, EnvValues, RunFiles, RunSpec } from './runner.types';
import { FolderMount, Labels } from '../integrations/docker/docker.types';
import { Mount, VolumeMount } from '../integrations/docker/docker.types';
import { UnlabelledBody, VolumeNames } from './runner.types';
import { Common, DockerRun } from '../helpers/constants';
import { StationRequested } from './station.message';
import { DockerEnv } from '../helpers/env.docker';

const { LABELS, ROLES, TARGETS }: typeof DockerRun = DockerRun;

function volume(source: string, target: string, readOnly: boolean = false): VolumeMount {
  const mount: VolumeMount = {
    Type: 'volume',
    Source: source,
    Target: target,
    ReadOnly: readOnly,
    // NOTE: starts empty, as in Kubernetes, and keeps the owner the first container gave it.
    VolumeOptions: { NoCopy: true },
  };

  return mount;
}

function folder(source: string | undefined, target: string): FolderMount[] {
  if (!source) return [];

  return [{ Type: 'bind', Source: source, Target: target, ReadOnly: true }];
}

function envList(values: EnvValues): string[] {
  const list: string[] = Object.entries(values).map(([name, value]) => `${name}=${value}`);

  return list;
}

function memoryLimit(memoryMb: number): { Memory: number; MemorySwap: number } {
  const bytes: number = memoryMb * DockerRun.BYTES_PER_MB;

  // NOTE: MemorySwap is memory and swap together, so equal means no swap.
  return { Memory: bytes, MemorySwap: bytes };
}

function commonEnv(request: StationRequested, settings: DockerSettings): EnvValues {
  const { docker, forgeApiUrl }: DockerSettings = settings;
  const { GITHUB_HOST, GITHUB_API_URL }: DockerEnv = docker;

  return {
    AGENT_TYPE: request.agent_type,
    RUN_ID: request.run_id.toLowerCase(),
    TICKET_ID: request.ticket_id,
    GITHUB_HOST,
    FORGE_API_URL: forgeApiUrl,
    ...(GITHUB_API_URL && { GITHUB_API_URL }),
  };
}

function prepareEnv(request: StationRequested, settings: DockerSettings): EnvValues {
  const { DOCKER_GITHUB_ORGANIZATIONS: logins }: DockerEnv = settings.docker;
  const common: EnvValues = commonEnv(request, settings);

  return {
    ...common,
    ...(logins.length && { GITHUB_ORG: request.organization.toLowerCase() }),
  };
}

// NOTE: a later one wins: the organization's file, the controller's values, the file for every run.
function agentEnv(
  request: StationRequested,
  settings: DockerSettings,
  { organizationEnv, everyRunEnv }: RunFiles,
): EnvValues {
  const { docker }: DockerSettings = settings;
  const common: EnvValues = commonEnv(request, settings);

  return {
    ...organizationEnv,
    ...common,
    GIT_AUTHOR_NAME: docker.GIT_AUTHOR_NAME,
    GIT_AUTHOR_EMAIL: docker.GIT_AUTHOR_EMAIL,
    LLM_BASE_URL: docker.LLM_BASE_URL,
    LLM_MODEL: docker.LLM_MODEL,
    LLM_API: docker.LLM_API,
    LLM_API_KEY: docker.LLM_API_KEY,
    RUN_CODE: request.run_code ?? Common.EMPTY_STRING,
    MCP_CODE: request.mcp_code ?? Common.EMPTY_STRING,
    AGENT_TIMEOUT: String(docker.AGENT_TIMEOUT),
    ...(docker.LLM_MODEL_OPTIONS && { LLM_MODEL_OPTIONS: docker.LLM_MODEL_OPTIONS }),
    ...everyRunEnv,
  };
}

function agentBody(
  { docker }: DockerSettings,
  { command, memoryMb, env, mounts }: AgentContainer,
): UnlabelledBody {
  const body: UnlabelledBody = {
    Image: docker.AGENT_IMAGE,
    User: DockerRun.USER,
    Entrypoint: [...command],
    Cmd: [],
    Env: envList(env),
    HostConfig: {
      NetworkMode: docker.DOCKER_NETWORK,
      CapDrop: [DockerRun.ALL_CAPABILITIES],
      CapAdd: [],
      SecurityOpt: [DockerRun.NO_NEW_PRIVILEGES],
      RestartPolicy: { Name: DockerRun.NO_RESTART },
      Mounts: mounts,
      ...memoryLimit(memoryMb),
    },
  };

  return body;
}

// NOTE: a new volume belongs to root and the agent is not root; Docker has no fsGroup to fix that.
function volumesBody(image: string, volumes: VolumeNames): UnlabelledBody {
  const mounts: VolumeMount[] = [
    volume(volumes.workspace, TARGETS.WORKSPACE),
    volume(volumes.out, TARGETS.OUT),
    volume(volumes.meta, TARGETS.META),
    volume(volumes.githubToken, TARGETS.GITHUB_TOKEN),
  ];

  const targets: string[] = mounts.map(({ Target }) => Target);
  const body: UnlabelledBody = {
    Image: image,
    User: DockerRun.ROOT_USER,
    Entrypoint: [DockerRun.CHOWN_COMMAND, DockerRun.USER, ...targets],
    Cmd: [],
    Env: [],
    HostConfig: {
      NetworkMode: DockerRun.NO_NETWORK,
      CapDrop: [DockerRun.ALL_CAPABILITIES],
      CapAdd: [DockerRun.CHOWN_CAPABILITY],
      SecurityOpt: [DockerRun.NO_NEW_PRIVILEGES],
      RestartPolicy: { Name: DockerRun.NO_RESTART },
      Mounts: mounts,
    },
  };

  return body;
}

function prepareMounts(volumes: VolumeNames, { githubApp, context }: RunFiles): Mount[] {
  const mounts: Mount[] = [
    volume(volumes.workspace, TARGETS.WORKSPACE),
    volume(volumes.meta, TARGETS.META),
    volume(volumes.githubToken, TARGETS.GITHUB_TOKEN),
    ...folder(githubApp, TARGETS.GITHUB_APP),
    ...folder(context, TARGETS.CONTEXT),
  ];

  return mounts;
}

function agentMounts(volumes: VolumeNames, { config }: RunFiles): Mount[] {
  const mounts: Mount[] = [
    volume(volumes.workspace, TARGETS.WORKSPACE),
    volume(volumes.out, TARGETS.OUT),
    volume(volumes.meta, TARGETS.META, true),
    volume(volumes.githubToken, TARGETS.GITHUB_TOKEN, true),
    ...folder(config, TARGETS.CONFIG),
  ];

  return mounts;
}

function volumeNames(base: string): VolumeNames {
  const volumes: VolumeNames = {
    workspace: `${base}-workspace`,
    out: `${base}-out`,
    meta: `${base}-meta`,
    githubToken: `${base}-github-token`,
  };

  return volumes;
}

function prepareContainer(
  request: StationRequested,
  settings: DockerSettings,
  files: RunFiles,
  volumes: VolumeNames,
): AgentContainer {
  const container: AgentContainer = {
    command: DockerRun.PREPARE_COMMAND,
    memoryMb: settings.docker.AGENT_PREPARE_MEMORY_MB,
    env: prepareEnv(request, settings),
    mounts: prepareMounts(volumes, files),
  };

  return container;
}

function agentContainer(
  request: StationRequested,
  settings: DockerSettings,
  files: RunFiles,
  volumes: VolumeNames,
): AgentContainer {
  const container: AgentContainer = {
    command: DockerRun.AGENT_COMMAND,
    memoryMb: settings.docker.AGENT_MEMORY_MB,
    env: agentEnv(request, settings, files),
    mounts: agentMounts(volumes, files),
  };

  return container;
}

function runLabels(prefix: string, request: StationRequested): Labels {
  const labels: Labels = {
    [LABELS.OWNER]: prefix,
    [LABELS.RUN_ID]: request.run_id.toLowerCase(),
    // NOTE: lower case, since a label filter matches exactly and forge may send either case.
    [LABELS.TICKET_ID]: request.ticket_id.toLowerCase(),
  };

  return labels;
}

function containerSpec(
  base: string,
  labels: Labels,
  role: ContainerRole,
  body: UnlabelledBody,
): ContainerSpec {
  const ownLabels: Labels = { ...labels, [LABELS.ROLE]: role };

  return { name: `${base}-${role}`, body: { ...body, Labels: ownLabels } };
}

// NOTE: mirrors the agent chart's Job template; a change there belongs here too.
export function buildRunSpec(
  request: StationRequested,
  settings: DockerSettings,
  files: RunFiles,
): RunSpec {
  const { DOCKER_PREFIX: prefix, AGENT_IMAGE: image }: DockerEnv = settings.docker;
  const runId: string = request.run_id.toLowerCase();
  const base: string = `${prefix}-${runId}`;
  const labels: Labels = runLabels(prefix, request);
  const volumes: VolumeNames = volumeNames(base);
  const prepare: AgentContainer = prepareContainer(request, settings, files, volumes);
  const agent: AgentContainer = agentContainer(request, settings, files, volumes);
  const chownBody: UnlabelledBody = volumesBody(image, volumes);
  const prepareBody: UnlabelledBody = agentBody(settings, prepare);
  const runBody: UnlabelledBody = agentBody(settings, agent);

  return {
    runId,
    labels,
    volumes: Object.values(volumes),
    containers: {
      volumes: containerSpec(base, labels, ROLES.VOLUMES, chownBody),
      prepare: containerSpec(base, labels, ROLES.PREPARE, prepareBody),
      agent: containerSpec(base, labels, ROLES.AGENT, runBody),
    },
  };
}
