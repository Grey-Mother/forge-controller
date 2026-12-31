import { dockerSettings, filesFolder, githubApp, stationRequest } from '../utils/docker-run';
import { ContainerSpec, DockerSettings, RunSpec } from '../../src/runner/runner.types';
import { loadYaml, V1Container, V1Job, V1VolumeMount } from '@kubernetes/client-node';
import { FolderMount, Mount } from '../../src/integrations/docker/docker.types';
import { ContainerBody } from '../../src/integrations/docker/docker.types';
import { readRunFiles, verifyFiles } from '../../src/runner/docker-files';
import { StationRequested } from '../../src/runner/station.message';
import { buildRunSpec } from '../../src/runner/docker-spec';
import { RunFiles } from '../../src/runner/runner.types';
import { chmodSync, readFileSync, rmSync } from 'fs';
import { join } from 'path';
import { vi } from 'vitest';

describe('The containers of a Docker run', function () {
  const TEMPLATE: V1Job = loadYaml<V1Job>(
    readFileSync(join(__dirname, '../fixtures/agent-job-template.yaml'), 'utf8'),
  );

  const RUN_CODE: string = 'a'.repeat(64);
  const MCP_CODE: string = 'b'.repeat(64);
  const TWO_ORGANIZATIONS: Record<string, string> = {
    ...githubApp('github-app-org-a'),
    ...githubApp('github-app-org-b'),
    'org-context-org-a/docs.md': 'a',
    'org-context-org-b/docs.md': 'b',
    'agent-code.org-a/system.md': 'a',
    'agent-code.org-b/system.md': 'b',
    'agent-env': 'SHARED=every-run\nLLM_MODEL=every-run',
    'agent-env-org-a': 'TOKEN=value-of-a\nLLM_MODEL=org\nSHARED=org\nRUN_ID=org',
    'agent-env-org-b': 'TOKEN=value-of-b\nONLY_B=1',
  };

  let folder: string;
  let request: StationRequested;

  async function specOf(settings: DockerSettings): Promise<RunSpec> {
    const files: RunFiles = await readRunFiles(settings.docker, request);
    const spec: RunSpec = buildRunSpec(request, settings, files);

    return spec;
  }

  function useFiles(files: Record<string, string>): void {
    rmSync(folder, { recursive: true, force: true });
    folder = filesFolder(files);
  }

  function isInput({ mountPath }: V1VolumeMount): boolean {
    const input: boolean = mountPath === '/input';

    return input;
  }

  function isRoot(): boolean {
    const root: boolean = process.geteuid?.() === 0;

    return root;
  }

  function several(): DockerSettings {
    const settings: DockerSettings = dockerSettings({
      DOCKER_FILES_DIR: folder,
      DOCKER_GITHUB_ORGANIZATIONS: ['org-a', 'org-b'],
    });

    return settings;
  }

  function envOf({ Env }: ContainerBody): Record<string, string> {
    const pairs: [string, string][] = Env.map((line) => {
      const [name]: string[] = line.split('=', 1);

      return [name, line.slice(name.length + 1)];
    });

    const env: Record<string, string> = Object.fromEntries(pairs);

    return env;
  }

  function mountsOf({ HostConfig }: ContainerBody): Record<string, boolean> {
    const mounts: Record<string, boolean> = Object.fromEntries(
      HostConfig.Mounts.map(({ Target, ReadOnly }) => [Target, ReadOnly]),
    );

    return mounts;
  }

  function hostPaths({ HostConfig }: ContainerBody): string[] {
    const isFolder = (mount: Mount): mount is FolderMount => mount.Type === 'bind';
    const paths: string[] = HostConfig.Mounts.filter(isFolder).map(({ Source }) => Source);

    return paths;
  }

  beforeEach(function () {
    request = stationRequest({ run_code: RUN_CODE, mcp_code: MCP_CODE });
    folder = filesFolder({
      ...githubApp(),
      'org-context/docs.md': 'docs',
      'agent-code/system.md': 'prompt',
    });
  });

  afterEach(function () {
    vi.restoreAllMocks();
    rmSync(folder, { recursive: true, force: true });
  });

  describe('compared with the Job template', function () {
    const { initContainers = [], containers }: { [name: string]: V1Container[] } = {
      initContainers: TEMPLATE.spec!.template.spec!.initContainers!,
      containers: TEMPLATE.spec!.template.spec!.containers,
    };

    it.each([
      { role: 'prepare' as const, job: initContainers[0], memory: 1024, newer: [] },
      // NOTE: the agent chart sets LLM_API too; the template's copy here is older.
      { role: 'agent' as const, job: containers[0], memory: 6144, newer: ['LLM_API'] },
    ])('should give $role the same env, mounts, command and memory', async function (row) {
      const { role, job, memory, newer }: typeof row = row;
      const settings: DockerSettings = dockerSettings({ DOCKER_FILES_DIR: folder });
      const { containers: made }: RunSpec = await specOf(settings);
      const { body }: ContainerSpec = made[role];
      const names: string[] = job.env!.map(({ name }) => name);
      const mounts: [string, boolean][] = job
        .volumeMounts!.filter((mount) => !isInput(mount))
        .map(({ mountPath, readOnly = false }) => [mountPath, readOnly]);

      expect(Object.keys(envOf(body)).toSorted()).toEqual([...names, ...newer].toSorted());
      expect(mountsOf(body)).toEqual(Object.fromEntries(mounts));
      expect(body.Entrypoint).toEqual(job.command);
      expect(job.resources!.limits!.memory).toBe(`${memory / 1024}Gi`);
      expect(body).toMatchObject({
        Image: 'agent:v1',
        User: '1000:1000',
        Cmd: [],
        HostConfig: {
          NetworkMode: 'forge',
          CapDrop: ['ALL'],
          CapAdd: [],
          SecurityOpt: ['no-new-privileges'],
          RestartPolicy: { Name: 'no' },
          Memory: memory * 1024 * 1024,
          MemorySwap: memory * 1024 * 1024,
        },
      });
    });
  });

  it('should name and label everything after the run', async function () {
    request = stationRequest({ run_id: request.run_id.toUpperCase() });

    const runId: string = request.run_id.toLowerCase();
    const spec: RunSpec = await specOf(dockerSettings({ DOCKER_FILES_DIR: folder }));
    const labels: object = {
      'forge.owner': 'forge',
      'forge.run-id': runId,
      'forge.ticket-id': request.ticket_id,
    };

    expect(spec.labels).toEqual(labels);
    expect(spec.volumes).toEqual(
      ['workspace', 'out', 'meta', 'github-token'].map((name) => `forge-${runId}-${name}`),
    );

    for (const [role, { name, body }] of Object.entries(spec.containers)) {
      expect(name).toBe(`forge-${runId}-${role}`);
      expect(body.Labels).toEqual({ ...labels, 'forge.role': role });
    }
  });

  it('should give the volumes to the agent user with a container that can do nothing else', async function () {
    const spec: RunSpec = await specOf(dockerSettings({ DOCKER_FILES_DIR: folder }));
    const { body }: ContainerSpec = spec.containers.volumes;

    expect(body).toMatchObject({
      User: '0:0',
      Entrypoint: ['chown', '1000:1000', '/workspace', '/out', '/meta', '/secrets/github'],
      Env: [],
      HostConfig: { NetworkMode: 'none', CapDrop: ['ALL'], CapAdd: ['CHOWN'] },
    });

    expect(hostPaths(body)).toEqual([]);
  });

  it('should set the values of the run and the optional settings', async function () {
    const settings: DockerSettings = dockerSettings({
      DOCKER_FILES_DIR: folder,
      GITHUB_API_URL: 'http://github/api',
      LLM_API_KEY: 'key',
      LLM_MODEL: 'model',
      LLM_MODEL_OPTIONS: '{}',
    });

    const { containers }: RunSpec = await specOf(settings);
    const { prepare, agent }: RunSpec['containers'] = containers;
    const common: Record<string, string> = {
      AGENT_TYPE: 'code',
      RUN_ID: request.run_id,
      TICKET_ID: request.ticket_id,
      GITHUB_HOST: 'github.com',
      GITHUB_API_URL: 'http://github/api',
      FORGE_API_URL: 'http://forge:3000',
    };

    expect(envOf(prepare.body)).toEqual(common);
    expect(envOf(agent.body)).toEqual({
      ...common,
      GIT_AUTHOR_NAME: 'grey-mother-agent',
      GIT_AUTHOR_EMAIL: 'grey-mother-agent@users.noreply.github.com',
      LLM_BASE_URL: '',
      LLM_MODEL: 'model',
      LLM_API: 'auto',
      LLM_API_KEY: 'key',
      LLM_MODEL_OPTIONS: '{}',
      RUN_CODE,
      MCP_CODE,
      AGENT_TIMEOUT: '2700',
    });
  });

  it('should read only the env file of every run with one organization', async function () {
    useFiles({
      ...githubApp(),
      'agent-env': 'TOKEN=every-run\nLLM_MODEL=every-run',
      'agent-env-org-a': 'ONLY_A=1',
    });

    const settings: DockerSettings = dockerSettings({
      DOCKER_FILES_DIR: folder,
      LLM_MODEL: 'model',
    });

    const { containers }: RunSpec = await specOf(settings);
    const { prepare, agent }: RunSpec['containers'] = containers;

    expect(envOf(agent.body)).toMatchObject({ TOKEN: 'every-run', LLM_MODEL: 'every-run' });
    expect(envOf(agent.body)).not.toHaveProperty('ONLY_A');
    expect(envOf(prepare.body)).not.toHaveProperty('TOKEN');
    expect(envOf(prepare.body)).not.toHaveProperty('ONLY_A');
  });

  it('should leave out optional folders that are not there', async function () {
    useFiles(githubApp());

    const settings: DockerSettings = dockerSettings({ DOCKER_FILES_DIR: folder });
    const { containers }: RunSpec = await specOf(settings);
    const { prepare, agent }: RunSpec['containers'] = containers;

    expect(hostPaths(prepare.body)).toEqual([join(folder, 'github-app')]);
    expect(hostPaths(agent.body)).toEqual([]);
  });

  it('should reject a file where an optional folder belongs', async function () {
    useFiles({ ...githubApp(), 'org-context': 'a file' });

    const settings: DockerSettings = dockerSettings({ DOCKER_FILES_DIR: folder });

    await expect(specOf(settings)).rejects.toThrow(
      `'${join(folder, 'org-context')}' is not a folder`,
    );
  });

  describe('with several organizations', function () {
    beforeEach(function () {
      useFiles(TWO_ORGANIZATIONS);
    });

    it('should hold only the files and values of its own organization', async function () {
      const spec: RunSpec = await specOf(several());
      const { prepare, agent }: RunSpec['containers'] = spec.containers;
      const text: string = JSON.stringify(spec);

      expect(hostPaths(prepare.body)).toEqual([
        join(folder, 'github-app-org-a'),
        join(folder, 'org-context-org-a'),
      ]);

      expect(hostPaths(agent.body)).toEqual([join(folder, 'agent-code.org-a')]);
      expect(envOf(prepare.body)).toMatchObject({ GITHUB_ORG: 'org-a' });
      expect(envOf(agent.body)).not.toHaveProperty('GITHUB_ORG');
      expect(text).not.toContain('org-b');
      expect(text).not.toContain('value-of-b');
      expect(text).not.toContain('ONLY_B');
    });

    it('should let the controller win over the organization, and every-run over both', async function () {
      const { containers }: RunSpec = await specOf(several());
      const { prepare, agent }: RunSpec['containers'] = containers;

      expect(envOf(agent.body)).toMatchObject({
        TOKEN: 'value-of-a',
        SHARED: 'every-run',
        LLM_MODEL: 'every-run',
        RUN_ID: request.run_id,
      });

      expect(envOf(prepare.body)).not.toHaveProperty('TOKEN');
    });

    it('should refuse an organization that is not listed', async function () {
      request = stationRequest({ organization: 'org-c' });

      await expect(specOf(several())).rejects.toThrow(
        "Organization 'org-c' is not in DOCKER_GITHUB_ORGANIZATIONS",
      );
    });

    it('should never mount the socket, the whole folder or the App key where it must not', async function () {
      const { containers }: RunSpec = await specOf(several());
      const { volumes, prepare, agent }: RunSpec['containers'] = containers;
      const paths: string[] = [volumes, prepare, agent].flatMap(({ body }) => hostPaths(body));

      expect(paths).not.toContain(folder);
      expect(paths.join()).not.toContain('docker.sock');
      expect(hostPaths(agent.body).join()).not.toContain('github-app');
    });
  });

  describe('verifyFiles', function () {
    beforeEach(function () {
      vi.spyOn(process, 'getuid').mockReturnValue(1000);
    });

    it('should pass when every GitHub App file is readable', async function () {
      const { docker }: DockerSettings = dockerSettings({ DOCKER_FILES_DIR: folder });

      await expect(verifyFiles(docker)).resolves.toBeUndefined();
    });

    it.each([{ userId: 0 }, { userId: 1001 }])(
      'should refuse to run as user $userId',
      async function ({ userId }) {
        vi.spyOn(process, 'getuid').mockReturnValue(userId);

        const { docker }: DockerSettings = dockerSettings({ DOCKER_FILES_DIR: folder });

        await expect(verifyFiles(docker)).rejects.toThrow(
          `With RUNNER_BACKEND=docker the controller must run as user 1000, not ${userId}`,
        );
      },
    );

    it('should name the file of the organization that is missing', async function () {
      useFiles(TWO_ORGANIZATIONS);
      rmSync(join(folder, 'github-app-org-b/app-id'));

      await expect(verifyFiles(several().docker)).rejects.toThrow(
        `User 1000 cannot read '${join(folder, 'github-app-org-b/app-id')}'`,
      );
    });

    // NOTE: root reads every file, so there is nothing to see as root.
    it.skipIf(isRoot())('should name an unreadable file', async function () {
      const path: string = join(folder, 'github-app/private-key.pem');

      chmodSync(path, 0o000);

      const { docker }: DockerSettings = dockerSettings({ DOCKER_FILES_DIR: folder });

      await expect(verifyFiles(docker)).rejects.toThrow(`User 1000 cannot read '${path}'`);
    });
  });
});
