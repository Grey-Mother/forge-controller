import { StationRequested } from '../../src/runner/station.message';
import { DockerSettings } from '../../src/runner/runner.types';
import { mkdirSync, mkdtempSync, writeFileSync } from 'fs';
import { DockerEnv } from '../../src/helpers/env.docker';
import { dirname, join } from 'path';
import { randomUUID } from 'crypto';
import { tmpdir } from 'os';

export function stationRequest(overrides: Partial<StationRequested> = {}): StationRequested {
  const request: StationRequested = {
    run_id: randomUUID(),
    ticket_id: randomUUID(),
    ticket_key: 'GM-42',
    station: 'build',
    agent_type: 'code',
    attempt: 1,
    repositories: ['o/r'],
    organization: 'Org-A',
    ...overrides,
  };

  return request;
}

export function dockerSettings(
  docker: Partial<DockerEnv> = {},
  settings: Partial<DockerSettings> = {},
): DockerSettings {
  const all: DockerSettings = {
    forgeApiUrl: 'http://forge:3000',
    deadlineSeconds: 3300,
    maxWorkers: 1,
    ...settings,
    docker: {
      AGENT_IMAGE: 'agent:v1',
      DOCKER_NETWORK: 'forge',
      DOCKER_FILES_DIR: '/files',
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
      ...docker,
    },
  };

  return all;
}

// NOTE: writes files, given by their path in the folder, to a new DOCKER_FILES_DIR.
export function filesFolder(files: Record<string, string>): string {
  const folder: string = mkdtempSync(join(tmpdir(), 'docker-files-'));

  for (const [name, text] of Object.entries(files)) {
    const path: string = join(folder, name);

    mkdirSync(dirname(path), { recursive: true });
    writeFileSync(path, text);
  }

  return folder;
}

export function githubApp(folder: string = 'github-app'): Record<string, string> {
  const files: Record<string, string> = {
    [`${folder}/app-id`]: '1',
    [`${folder}/private-key.pem`]: 'key',
    [`${folder}/org`]: 'org',
  };

  return files;
}
