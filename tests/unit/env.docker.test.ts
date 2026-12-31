import { DockerEnv } from '../../src/helpers/env.docker';
import { vi } from 'vitest';

// NOTE: envalid binds console.error when it is first imported, so it is replaced before that.
const { report } = vi.hoisted(() => {
  const report = vi.fn();

  console.error = report;

  return { report };
});

describe('loadDockerEnv', function () {
  type Values = Record<string, string | undefined>;
  type DockerModule = typeof import('../../src/helpers/env.docker');

  const DEADLINE: number = 3300;
  const REQUIRED: Values = {
    AGENT_IMAGE: 'ghcr.io:443/grey-mother/agent:v1',
    DOCKER_NETWORK: 'forge',
    DOCKER_FILES_DIR: '/srv/forge/files',
  };

  const OPTIONAL: Values = {
    DOCKER_GITHUB_ORGANIZATIONS: undefined,
    DOCKER_PREFIX: undefined,
    DOCKER_SOCKET_PATH: undefined,
    AGENT_PREPARE_MEMORY_MB: undefined,
    AGENT_MEMORY_MB: undefined,
    AGENT_TIMEOUT: undefined,
    GITHUB_HOST: undefined,
    GITHUB_API_URL: undefined,
    GIT_AUTHOR_NAME: undefined,
    GIT_AUTHOR_EMAIL: undefined,
    LLM_API: undefined,
    LLM_BASE_URL: undefined,
    LLM_API_KEY: undefined,
    LLM_MODEL: undefined,
    LLM_MODEL_OPTIONS: undefined,
  };

  async function load(values: Values, deadline: number = DEADLINE): Promise<DockerEnv> {
    const all: Values = { ...OPTIONAL, ...REQUIRED, ...values };

    for (const [name, value] of Object.entries(all)) vi.stubEnv(name, value);

    const { loadDockerEnv }: DockerModule = await vi.importActual('../../src/helpers/env.docker');
    const docker: DockerEnv = loadDockerEnv(deadline);

    return docker;
  }

  beforeEach(function () {
    report.mockClear();
    vi.spyOn(process, 'exit').mockImplementation((code) => {
      throw new Error(`process.exit(${code})`);
    });
  });

  afterEach(function () {
    vi.unstubAllEnvs();
    vi.restoreAllMocks();
  });

  it('should need only the image, the network and the folder', async function () {
    const docker: DockerEnv = await load({});

    expect({ ...docker }).toEqual({
      ...REQUIRED,
      DOCKER_GITHUB_ORGANIZATIONS: [],
      DOCKER_PREFIX: 'forge',
      DOCKER_SOCKET_PATH: '/var/run/docker.sock',
      AGENT_PREPARE_MEMORY_MB: 1024,
      AGENT_MEMORY_MB: 6144,
      AGENT_TIMEOUT: 2700,
      GITHUB_HOST: 'github.com',
      GITHUB_API_URL: '',
      GIT_AUTHOR_NAME: 'grey-mother-agent',
      GIT_AUTHOR_EMAIL: 'grey-mother-agent@users.noreply.github.com',
      LLM_API: 'auto',
      LLM_BASE_URL: '',
      LLM_API_KEY: '',
      LLM_MODEL: '',
      LLM_MODEL_OPTIONS: '',
    });
  });

  it('should lower and trim the organizations', async function () {
    const docker: DockerEnv = await load({ DOCKER_GITHUB_ORGANIZATIONS: ' Org-A, org-b,' });

    expect(docker.DOCKER_GITHUB_ORGANIZATIONS).toEqual(['org-a', 'org-b']);
  });

  it.each([
    { name: 'AGENT_IMAGE', value: undefined },
    { name: 'AGENT_IMAGE', value: 'localhost:5000/agent' },
    { name: 'DOCKER_NETWORK', value: '' },
    { name: 'DOCKER_FILES_DIR', value: 'files' },
    { name: 'DOCKER_GITHUB_ORGANIZATIONS', value: 'org-a,../org-b' },
    { name: 'DOCKER_PREFIX', value: 'Forge_1' },
    { name: 'DOCKER_SOCKET_PATH', value: 'docker.sock' },
    { name: 'AGENT_MEMORY_MB', value: '0' },
    { name: 'AGENT_TIMEOUT', value: '3300' },
    { name: 'AGENT_TIMEOUT', value: '0' },
    { name: 'LLM_API', value: 'other' },
  ])('should stop when $name is $value', async function ({ name, value }) {
    await expect(load({ [name]: value })).rejects.toThrow('process.exit(1)');
    expect(report).toHaveBeenCalledWith(expect.stringContaining(name));
  });

  it('should stop when the default agent timeout is not below the deadline', async function () {
    await expect(load({}, 2700)).rejects.toThrow('process.exit(1)');
    expect(report).toHaveBeenCalledWith(expect.stringContaining('AGENT_TIMEOUT'));
  });
});
