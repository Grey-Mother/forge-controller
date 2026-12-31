export type Labels = Record<string, string>;

export type ContainerState =
  'created' | 'running' | 'paused' | 'restarting' | 'removing' | 'exited' | 'dead';

// NOTE: only what the controller reads; the env in Docker's own answer holds secrets.
export interface DockerContainer {
  name: string;
  labels: Labels;
  state: ContainerState;
  exitCode: number;
  oomKilled: boolean;
  createdMs: number;
  finishedMs: number;
}

export interface DockerVolume {
  name: string;
  labels: Labels;
}

export interface VolumeMount {
  Type: 'volume';
  Source: string;
  Target: string;
  ReadOnly: boolean;
  VolumeOptions: { NoCopy: true };
}

export interface FolderMount {
  Type: 'bind';
  Source: string;
  Target: string;
  ReadOnly: true;
}

export type Mount = VolumeMount | FolderMount;

// NOTE: the body of Docker's `POST /containers/create`, as far as the controller fills it.
export interface ContainerBody {
  Image: string;
  User: string;
  Entrypoint: string[];
  Cmd: string[];
  Env: string[];
  Labels: Labels;
  HostConfig: {
    NetworkMode: string;
    CapDrop: string[];
    CapAdd: string[];
    SecurityOpt: string[];
    RestartPolicy: { Name: 'no' };
    Mounts: Mount[];
    Memory?: number;
    MemorySwap?: number;
  };
}

export interface ContainerSummary {
  Id: string;
}

export interface ContainerDetails {
  Name: string;
  Created: string;
  Config: { Labels: Labels };
  State: { Status: ContainerState; ExitCode: number; OOMKilled: boolean; FinishedAt: string };
}

// NOTE: Docker answers null instead of an empty list.
export interface VolumeList {
  Volumes: { Name: string; Labels: Labels | null }[] | null;
}

export interface DockerCall {
  method: 'GET' | 'POST' | 'DELETE';
  path: string;
  params?: Record<string, string | number | boolean>;
  body?: object;
  timeoutMs?: number;
  // NOTE: statuses besides 2xx that count as done.
  accepts?: number[];
  responseType?: 'json' | 'stream';
  // NOTE: ends the call early, besides its timeout.
  stop?: AbortSignal;
}
