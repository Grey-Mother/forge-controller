import axios, { AxiosError, AxiosInstance, AxiosResponse, isAxiosError } from 'axios';
import { ContainerBody, ContainerDetails, ContainerSummary } from './docker.types';
import { DockerContainer, DockerVolume, VolumeList } from './docker.types';
import { isSuccess } from '../../helpers/http-status';
import { ConflictError } from '../../helpers/errors';
import { DockerCall, Labels } from './docker.types';
import { Docker } from '../../helpers/constants';
import { StatusCodes } from 'http-status-codes';
import { isString } from '../../helpers/guards';
import { createInterface } from 'readline';
import { Readable } from 'stream';

// NOTE: names the call and Docker's message only: a request body holds secrets.
export class DockerError extends Error {
  override readonly name = 'DockerError';

  constructor(
    { method, path }: DockerCall,
    reason: string,
    readonly status?: number,
  ) {
    super(`Docker ${method} ${path} failed: ${reason}`);
  }
}

function isCancelled(err: unknown): boolean {
  const cancelled: boolean = isAxiosError(err) && err.code === AxiosError.ERR_CANCELED;

  return cancelled;
}

function isConflict(status: number): boolean {
  const conflict: boolean = status === StatusCodes.CONFLICT;

  return conflict;
}

function isNotFound(status: number): boolean {
  const notFound: boolean = status === StatusCodes.NOT_FOUND;

  return notFound;
}

function labelFilter(labels: Labels): string {
  const label: string[] = Object.entries(labels).map(([key, value]) => `${key}=${value}`);
  const filter: string = JSON.stringify({ label });

  return filter;
}

function noAnswerReason(err: unknown, timeoutMs: number, stop?: AbortSignal): string {
  if (stop?.aborted) return 'stopped before it finished';

  const failure: string = err instanceof Error ? err.message : String(err);
  const reason: string = isCancelled(err) ? `no answer within ${timeoutMs}ms` : failure;

  return reason;
}

function errorMessage(data: unknown): string {
  const { message }: { message?: unknown } = Object(data);
  const text: string = isString(message) ? message : 'no message';

  return text;
}

function toContainer({ Name, Created, Config, State }: ContainerDetails): DockerContainer {
  const container: DockerContainer = {
    name: Name.replace(/^\//, ''),
    labels: Config.Labels,
    state: State.Status,
    exitCode: State.ExitCode,
    oomKilled: State.OOMKilled,
    createdMs: Date.parse(Created),
    finishedMs: Date.parse(State.FinishedAt),
  };

  return container;
}

// NOTE: only the Docker Engine API calls the backend needs, so no Docker package is installed.
export class DockerClient {
  private readonly http: AxiosInstance;

  constructor(socketPath: string) {
    this.http = axios.create({
      baseURL: Docker.BASE_URL,
      socketPath,
      proxy: false,
      maxRedirects: 0,
      validateStatus: () => true,
    });
  }

  async ping(): Promise<void> {
    await this.call({ method: 'GET', path: '/_ping' });
  }

  async inspectNetwork(name: string): Promise<void> {
    const id: string = encodeURIComponent(name);

    await this.call({ method: 'GET', path: `/networks/${id}` });
  }

  async listContainers(labels: Labels): Promise<DockerContainer[]> {
    const filters: string = labelFilter(labels);
    const { data }: AxiosResponse<ContainerSummary[]> = await this.call({
      method: 'GET',
      path: '/containers/json',
      params: { all: true, filters },
    });

    // NOTE: only the inspect call has the exit code, the out-of-memory flag and the times.
    const inspections: Promise<DockerContainer | undefined>[] = data.map(({ Id }) =>
      this.inspectContainer(Id),
    );

    const found: (DockerContainer | undefined)[] = await Promise.all(inspections);
    const containers: DockerContainer[] = found.filter((container) => container !== undefined);

    return containers;
  }

  private async inspectContainer(name: string): Promise<DockerContainer | undefined> {
    const { status, data }: AxiosResponse<ContainerDetails> = await this.call({
      method: 'GET',
      path: `/containers/${name}/json`,
      accepts: [StatusCodes.NOT_FOUND],
    });

    if (isNotFound(status)) return undefined;

    const container: DockerContainer = toContainer(data);

    return container;
  }

  async createContainer(name: string, body: ContainerBody): Promise<void> {
    const { status }: AxiosResponse = await this.call({
      method: 'POST',
      path: '/containers/create',
      params: { name },
      body,
      accepts: [StatusCodes.CONFLICT],
    });

    if (isConflict(status)) throw new ConflictError(`Container '${name}' already exists`);
  }

  async startContainer(name: string): Promise<void> {
    await this.call({
      method: 'POST',
      path: `/containers/${name}/start`,
      accepts: [StatusCodes.NOT_MODIFIED],
    });
  }

  // NOTE: 404 is accepted, since a container that is gone is stopped too.
  async stopContainer(name: string): Promise<void> {
    await this.call({
      method: 'POST',
      path: `/containers/${name}/stop`,
      params: { t: Docker.STOP_GRACE_SECONDS },
      timeoutMs: Docker.STOP_TIMEOUT_MS,
      accepts: [StatusCodes.NOT_MODIFIED, StatusCodes.NOT_FOUND],
    });
  }

  // NOTE: answers the exit code once the container has ended.
  async waitContainer(name: string): Promise<number> {
    const { data }: AxiosResponse<{ StatusCode: number }> = await this.call({
      method: 'POST',
      path: `/containers/${name}/wait`,
      timeoutMs: Docker.STOP_TIMEOUT_MS,
    });

    const { StatusCode: exitCode }: { StatusCode: number } = data;

    return exitCode;
  }

  async removeContainer(name: string): Promise<void> {
    await this.call({
      method: 'DELETE',
      path: `/containers/${name}`,
      params: { force: true, v: true },
      accepts: [StatusCodes.NOT_FOUND],
    });
  }

  async createVolume(name: string, labels: Labels): Promise<void> {
    await this.call({
      method: 'POST',
      path: '/volumes/create',
      body: { Name: name, Labels: labels },
    });
  }

  async listVolumes(labels: Labels): Promise<DockerVolume[]> {
    const filters: string = labelFilter(labels);
    const { data }: AxiosResponse<VolumeList> = await this.call({
      method: 'GET',
      path: '/volumes',
      params: { filters },
    });

    const volumes: DockerVolume[] = (data.Volumes ?? []).map(({ Name, Labels: own }) => ({
      name: Name,
      labels: own ?? {},
    }));

    return volumes;
  }

  async removeVolume(name: string): Promise<void> {
    await this.call({
      method: 'DELETE',
      path: `/volumes/${name}`,
      accepts: [StatusCodes.NOT_FOUND],
    });
  }

  async hasImage(image: string): Promise<boolean> {
    const { status }: AxiosResponse = await this.call({
      method: 'GET',
      path: `/images/${image}/json`,
      accepts: [StatusCodes.NOT_FOUND],
    });

    const present: boolean = !isNotFound(status);

    return present;
  }

  // NOTE: a pull answers 200 before it starts, so its failure is only in the stream.
  async pullImage(image: string, stop: AbortSignal): Promise<void> {
    const call: DockerCall = {
      method: 'POST',
      path: '/images/create',
      params: { fromImage: image },
      timeoutMs: Docker.PULL_TIMEOUT_MS,
      responseType: 'stream',
      stop,
    };

    const { data }: AxiosResponse<Readable> = await this.call(call);
    const error: string | undefined = await this.pullError(call, data);

    if (error) throw new DockerError(call, `${image}: ${error}`);
  }

  private async pullError(call: DockerCall, stream: Readable): Promise<string | undefined> {
    try {
      let error: string | undefined;

      // NOTE: read to the end, since Docker cancels a pull whose client goes away.
      for await (const line of createInterface({ input: stream })) {
        const progress: { error?: string } = line.trim() ? JSON.parse(line) : {};

        error ??= progress.error;
      }

      return error;
    } catch (err) {
      const reason: string = noAnswerReason(err, Docker.PULL_TIMEOUT_MS, call.stop);

      throw new DockerError(call, reason);
    }
  }

  private async call(call: DockerCall): Promise<AxiosResponse> {
    const { timeoutMs = Docker.CALL_TIMEOUT_MS, accepts = [] }: DockerCall = call;
    const response: AxiosResponse = await this.send(call, timeoutMs);
    const { status, data }: AxiosResponse = response;

    if (isSuccess(status) || accepts.includes(status)) return response;

    // NOTE: a refused pull's body is a stream, whose message is JSON like any other.
    const answer: unknown = data instanceof Readable ? await readJson(data) : data;
    const reason: string = errorMessage(answer);

    throw new DockerError(call, `${status} ${reason}`, status);
  }

  private async send(call: DockerCall, timeoutMs: number): Promise<AxiosResponse> {
    const { method, path, params, body, responseType = 'json', stop }: DockerCall = call;
    const timeout: AbortSignal = AbortSignal.timeout(timeoutMs);
    const signal: AbortSignal = stop ? AbortSignal.any([stop, timeout]) : timeout;

    try {
      const response: AxiosResponse = await this.http.request({
        method,
        url: path,
        params,
        data: body,
        responseType,
        signal,
      });

      return response;
    } catch (err) {
      // NOTE: no cause: axios keeps the request body, so the secrets, on its error.
      const reason: string = noAnswerReason(err, timeoutMs, stop);

      throw new DockerError(call, reason);
    }
  }
}

async function readJson(stream: Readable): Promise<unknown> {
  const chunks: Buffer[] = await stream.toArray();
  const text: string = Buffer.concat(chunks).toString();

  try {
    const json: unknown = JSON.parse(text);

    return json;
  } catch {
    return { message: text };
  }
}
