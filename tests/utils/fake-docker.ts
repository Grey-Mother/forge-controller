import { ContainerBody, ContainerState } from '../../src/integrations/docker/docker.types';
import { createServer, IncomingMessage, Server, ServerResponse } from 'http';
import { randomUUID } from 'crypto';
import { rmSync } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';

export interface FakeContainer {
  id: string;
  name: string;
  body: ContainerBody;
  state: ContainerState;
  exitCode: number;
  oomKilled: boolean;
  created: Date;
  finished: Date;
}

export interface FakeAnswer {
  status: number;
  body?: unknown;
}

interface VolumeBody {
  Name: string;
  Labels: Record<string, string>;
}

type Answer = FakeAnswer | undefined;

const NEVER: Date = new Date('0001-01-01T00:00:00Z');

function isPing(call: string): boolean {
  const matches: boolean = call === 'GET /_ping';

  return matches;
}

function isPull(call: string): boolean {
  const matches: boolean = call === 'POST /images/create';

  return matches;
}

function isVolumeList(call: string): boolean {
  const matches: boolean = call === 'GET /volumes';

  return matches;
}

function isVolumeCreate(call: string): boolean {
  const matches: boolean = call === 'POST /volumes/create';

  return matches;
}

function isContainerList(call: string): boolean {
  const matches: boolean = call === 'GET /containers/json';

  return matches;
}

function isContainerCreate(call: string): boolean {
  const matches: boolean = call === 'POST /containers/create';

  return matches;
}

function isInspect(action: string): boolean {
  const matches: boolean = action === 'json';

  return matches;
}

function isWait(action: string): boolean {
  const matches: boolean = action === 'wait';

  return matches;
}

function isStart(action: string): boolean {
  const matches: boolean = action === 'start';

  return matches;
}

function isRunning(state: ContainerState): boolean {
  const matches: boolean = state === 'running';

  return matches;
}

function isString(value: unknown): value is string {
  const matches: boolean = typeof value === 'string';

  return matches;
}

function isVolumeBody(body: object): body is VolumeBody {
  const matches: boolean = 'Name' in body && 'Labels' in body;

  return matches;
}

function known(names: Set<string>, name: string): FakeAnswer {
  const answer: FakeAnswer = names.has(name)
    ? { status: 200, body: {} }
    : { status: 404, body: { message: `${name} not found` } };

  return answer;
}

// NOTE: a Docker daemon with state, on a Unix socket, so the real client is tested with it.
export class FakeDocker {
  readonly socketPath: string = join(tmpdir(), `docker-${randomUUID()}.sock`);
  readonly containers: Map<string, FakeContainer> = new Map();
  readonly volumes: Map<string, Record<string, string>> = new Map();
  readonly networks: Set<string> = new Set(['forge']);
  readonly images: Set<string> = new Set();
  calls: string[] = [];
  // NOTE: an answer of its own for one call, given as `METHOD /path`; it wins over the state.
  intercept: (call: string) => Answer | Promise<Answer> = () => undefined;
  // NOTE: the lines a pull streams.
  pull: string[] = ['{"status":"Pulling"}'];
  // NOTE: false keeps a pull's stream open, as a slow download does.
  pullEnds: boolean = true;
  chownExitCode: number = 0;
  private readonly server: Server = createServer((req, res) => void this.answer(req, res));

  async listen(): Promise<void> {
    await new Promise<void>((resolve) => this.server.listen(this.socketPath, resolve));
  }

  async close(): Promise<void> {
    this.server.closeAllConnections();
    await new Promise((resolve) => this.server.close(resolve));
    rmSync(this.socketPath, { force: true });
  }

  container(name: string): FakeContainer {
    const container: FakeContainer | undefined = this.containers.get(name);

    if (!container) throw new Error(`No container ${name}`);

    return container;
  }

  exit(name: string, exitCode: number, oomKilled: boolean = false): void {
    Object.assign(this.container(name), {
      state: 'exited',
      exitCode,
      oomKilled,
      finished: new Date(),
    });
  }

  private async answer(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const chunks: Buffer[] = await req.toArray();
    const text: string = Buffer.concat(chunks).toString();
    const url: URL = new URL(req.url!, 'http://docker');
    const call: string = `${req.method} ${url.pathname.replace('/v1.44', '')}`;

    this.calls.push(call);

    const own: Answer = await this.intercept(call);
    const { status, body }: FakeAnswer =
      own ?? this.handle(call, url.searchParams, text ? JSON.parse(text) : {});

    res.writeHead(status, { 'content-type': 'application/json' });

    const content: string = isString(body) ? body : JSON.stringify(body);

    if (isPull(call) && !this.pullEnds) res.write(content);
    else res.end(content);
  }

  private handle(call: string, query: URLSearchParams, body: ContainerBody): FakeAnswer {
    if (isPing(call)) return { status: 200, body: 'OK' };

    const name: string = call.replace(/^GET \/(networks|images)\/|\/json$/g, '');
    const network: FakeAnswer = known(this.networks, name);
    const image: FakeAnswer = known(this.images, name);

    if (call.startsWith('GET /networks/')) return network;
    if (call.startsWith('GET /images/')) return image;

    if (isPull(call)) {
      this.images.add(query.get('fromImage')!);

      return { status: 200, body: this.pull.join('\r\n') };
    }

    const answer: FakeAnswer = call.includes('/volumes')
      ? this.handleVolume(call, query, body)
      : this.handleContainer(call, query, body);

    return answer;
  }

  private matches(query: URLSearchParams, labels: Record<string, string>): boolean {
    const { label }: { label: string[] } = JSON.parse(query.get('filters')!);
    const own: string[] = Object.entries(labels).map(([key, value]) => `${key}=${value}`);
    const matches: boolean = label.every((wanted) => own.includes(wanted));

    return matches;
  }

  private handleVolume(call: string, query: URLSearchParams, body: object): FakeAnswer {
    if (isVolumeList(call)) {
      const volumes: object[] = [...this.volumes]
        .filter(([, labels]) => this.matches(query, labels))
        .map(([Name, Labels]) => ({ Name, Labels }));

      return { status: 200, body: { Volumes: volumes.length ? volumes : null } };
    }

    if (isVolumeCreate(call)) {
      if (!isVolumeBody(body)) return { status: 400, body: { message: 'no name or labels' } };

      const { Name, Labels }: VolumeBody = body;

      this.volumes.set(Name, Labels);

      return { status: 201, body: {} };
    }

    const removed: boolean = this.volumes.delete(call.slice('DELETE /volumes/'.length));

    return { status: removed ? 204 : 404 };
  }

  private handleContainer(call: string, query: URLSearchParams, body: ContainerBody): FakeAnswer {
    if (isContainerList(call)) {
      const found: object[] = [...this.containers.values()]
        .filter(({ body: { Labels } }) => this.matches(query, Labels))
        .map(({ id: Id }) => ({ Id }));

      return { status: 200, body: found };
    }

    if (isContainerCreate(call)) {
      const created: FakeAnswer = this.create(query.get('name')!, body);

      return created;
    }

    const [, , key, action]: string[] = call.split(' ')[1].split('/').concat('');
    const container: FakeContainer | undefined = [...this.containers.values()].find(
      ({ id, name }) => id === key || name === key,
    );

    if (!container) return { status: 404, body: { message: `No such container: ${key}` } };

    if (call.startsWith('DELETE')) {
      this.containers.delete(container.name);

      return { status: 204 };
    }

    const answer: FakeAnswer = this.act(container, action);

    return answer;
  }

  private create(name: string, body: ContainerBody): FakeAnswer {
    if (this.containers.has(name)) return { status: 409, body: { message: 'name in use' } };

    const container: FakeContainer = {
      id: randomUUID(),
      name,
      body,
      state: 'created',
      exitCode: 0,
      oomKilled: false,
      created: new Date(),
      finished: NEVER,
    };

    this.containers.set(name, container);

    return { status: 201, body: { Id: container.id } };
  }

  private act(container: FakeContainer, action: string): FakeAnswer {
    const { name, body, state, exitCode, oomKilled, created, finished }: FakeContainer = container;

    if (isInspect(action)) {
      const details: object = {
        Name: `/${name}`,
        Created: created.toISOString(),
        Config: { Labels: body.Labels, Env: body.Env },
        State: {
          Status: state,
          ExitCode: exitCode,
          OOMKilled: oomKilled,
          FinishedAt: finished.toISOString(),
        },
      };

      return { status: 200, body: details };
    }

    if (isWait(action)) {
      this.exit(name, this.chownExitCode);

      return { status: 200, body: { StatusCode: this.chownExitCode } };
    }

    if (isStart(action)) {
      if (isRunning(state)) return { status: 304 };

      container.state = 'running';

      return { status: 204 };
    }

    if (!isRunning(state)) return { status: 304 };

    this.exit(name, 137);

    return { status: 204 };
  }
}
