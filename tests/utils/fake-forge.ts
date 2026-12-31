import { createServer, IncomingMessage, Server, ServerResponse } from 'http';
import { StationRequested } from '../../src/runner/station.message';
import { AddressInfo } from 'net';

export interface ForgeRun {
  request: StationRequested;
  status: string;
  error?: string;
  // NOTE: what the stub agent sent each time it started.
  starts: unknown[];
}

interface Answer {
  status: number;
  body: object;
}

const OPEN: string[] = ['requested', 'running'];

function isRunList({ pathname }: URL): boolean {
  const matches: boolean = pathname === '/v1/controller/runs';

  return matches;
}

function isGet(method: string | undefined): boolean {
  const matches: boolean = method === 'GET';

  return matches;
}

function isPost(method: string | undefined): boolean {
  const matches: boolean = method === 'POST';

  return matches;
}

function isRequested({ status }: ForgeRun): boolean {
  const matches: boolean = status === 'requested';

  return matches;
}

// NOTE: the routes of forge that a polling controller and an agent use, with their rules.
export class FakeForge {
  readonly token: string = 'controller-token';
  private readonly runs: Map<string, ForgeRun> = new Map();
  private readonly server: Server = createServer((req, res) => void this.answer(req, res));

  async listen(): Promise<number> {
    await new Promise<void>((resolve) => this.server.listen(0, '0.0.0.0', resolve));

    const { port }: AddressInfo = this.server.address() as AddressInfo;

    return port;
  }

  async close(): Promise<void> {
    this.server.closeAllConnections();
    await new Promise((resolve) => this.server.close(resolve));
  }

  add(request: StationRequested): ForgeRun {
    const run: ForgeRun = { request, status: 'requested', starts: [] };

    this.runs.set(request.run_id, run);

    return run;
  }

  private async answer(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const chunks: Buffer[] = await req.toArray();
    const text: string = Buffer.concat(chunks).toString();
    const url: URL = new URL(req.url!, 'http://forge');
    const { status, body }: Answer = this.handle(req, url, text ? JSON.parse(text) : {});

    res.writeHead(status, { 'content-type': 'application/json' });
    res.end(JSON.stringify(body));
  }

  private handle({ method, headers }: IncomingMessage, url: URL, body: object): Answer {
    if (isRunList(url)) {
      const allowed: boolean = headers.authorization === `Bearer ${this.token}`;

      const list: Answer = allowed ? this.controllerRuns(url) : { status: 401, body: {} };

      return list;
    }

    const parts: string[] = url.pathname.split('/');
    const run: ForgeRun | undefined = this.runs.get(parts.at(-1)!);

    if (isGet(method)) {
      const ticket: Answer = this.ticket(parts.at(-1)!);

      return ticket;
    }

    if (!run) return { status: 404, body: { description: 'No such run' } };

    if (isPost(method)) run.starts.push(body);
    else if (OPEN.includes(run.status)) Object.assign(run, body);

    return { status: 200, body: {} };
  }

  private controllerRuns({ searchParams }: URL): Answer {
    const sent: string[] = (searchParams.get('running') ?? '').split(',').filter(Boolean);
    const requested: StationRequested[] = [...this.runs.values()]
      .filter(isRequested)
      .map(({ request }) => request);

    const ended: string[] = sent.filter((id) => !OPEN.includes(this.runs.get(id)?.status ?? ''));

    return { status: 200, body: { requested, ended } };
  }

  private ticket(id: string): Answer {
    const runs: object[] = [...this.runs]
      .filter(([, { request }]) => request.ticket_id === id)
      .map(([runId, { status }]) => ({ id: runId, status }));

    return { status: 200, body: { id, runs } };
  }
}
