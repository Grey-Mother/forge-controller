import { DockerClient, DockerError } from '../../src/integrations/docker/docker.client';
import { ContainerBody } from '../../src/integrations/docker/docker.types';
import { FakeContainer, FakeDocker } from '../utils/fake-docker';
import { ConflictError } from '../../src/helpers/errors';
import { MockInstance, vi } from 'vitest';
import { randomUUID } from 'crypto';

describe('DockerClient', function () {
  const IMAGE: string = 'ghcr.io/grey-mother/agent:v1';
  const SECRET: string = 'llm-key-secret';

  let docker: FakeDocker;
  let client: DockerClient;
  let name: string;
  let body: ContainerBody;

  beforeEach(async function () {
    docker = new FakeDocker();
    await docker.listen();
    client = new DockerClient(docker.socketPath);
    name = randomUUID();
    body = {
      Image: IMAGE,
      User: '1000:1000',
      Entrypoint: ['node'],
      Cmd: [],
      Env: [`LLM_API_KEY=${SECRET}`],
      Labels: { owner: 'a' },
      HostConfig: {
        NetworkMode: 'forge',
        CapDrop: ['ALL'],
        CapAdd: [],
        SecurityOpt: [],
        RestartPolicy: { Name: 'no' },
        Mounts: [],
      },
    };
  });

  afterEach(async function () {
    vi.restoreAllMocks();
    await docker.close();
  });

  async function failureOf(work: Promise<void>): Promise<unknown> {
    try {
      await work;
    } catch (err) {
      return err;
    }

    throw new Error('It did not fail');
  }

  it('should call the versioned API over the socket', async function () {
    await client.ping();
    await client.inspectNetwork('forge');

    expect(docker.calls).toEqual(['GET /_ping', 'GET /networks/forge']);
  });

  it('should say which network is missing', async function () {
    await expect(client.inspectNetwork('other')).rejects.toThrow(
      'Docker GET /networks/other failed: 404 other not found',
    );
  });

  it('should name the socket when nothing answers on it', async function () {
    await expect(new DockerClient('/nowhere/docker.sock').ping()).rejects.toThrow(
      /^Docker GET \/_ping failed: .*\/nowhere\/docker\.sock/,
    );
  });

  it('should list only containers with every label, without their env', async function () {
    const other: string = randomUUID();

    await client.createContainer(name, body);
    await client.createContainer(other, { ...body, Labels: { owner: 'b' } });
    await client.startContainer(name);
    docker.exit(name, 137, true);

    const { created, finished }: FakeContainer = docker.container(name);
    const containers: unknown = await client.listContainers({ owner: 'a' });

    expect(containers).toEqual([
      {
        name,
        labels: { owner: 'a' },
        state: 'exited',
        exitCode: 137,
        oomKilled: true,
        createdMs: created.getTime(),
        finishedMs: finished.getTime(),
      },
    ]);
  });

  it('should leave out a container that goes away while it lists', async function () {
    await client.createContainer(name, body);

    const { id }: FakeContainer = docker.container(name);

    docker.intercept = (call) =>
      call === `GET /containers/${id}/json` ? { status: 404, body: {} } : undefined;

    await expect(client.listContainers({ owner: 'a' })).resolves.toEqual([]);
  });

  it('should turn a taken name into a ConflictError', async function () {
    await client.createContainer(name, body);

    await expect(client.createContainer(name, body)).rejects.toThrow(
      new ConflictError(`Container '${name}' already exists`),
    );
  });

  it('should take a repeated start and stop, and a missing container, as done', async function () {
    await client.createContainer(name, body);
    await client.startContainer(name);
    await client.startContainer(name);
    await client.stopContainer(name);
    await client.stopContainer(name);
    await client.removeContainer(name);
    await client.removeContainer(name);
    await client.stopContainer(name);
    await client.removeVolume(name);

    expect(docker.containers.size).toBe(0);
  });

  it('should reject a start of a missing container', async function () {
    await expect(client.startContainer(name)).rejects.toMatchObject({
      name: 'DockerError',
      status: 404,
      message: `Docker POST /containers/${name}/start failed: 404 No such container: ${name}`,
    });
  });

  it('should create, list and remove volumes', async function () {
    await expect(client.listVolumes({ owner: 'a' })).resolves.toEqual([]);
    await client.createVolume(name, { owner: 'a' });
    await client.createVolume(randomUUID(), { owner: 'b' });
    await expect(client.listVolumes({ owner: 'a' })).resolves.toEqual([
      { name, labels: { owner: 'a' } },
    ]);

    await client.removeVolume(name);
    await expect(client.listVolumes({ owner: 'a' })).resolves.toEqual([]);
  });

  it('should answer the exit code of a container it waits for', async function () {
    docker.chownExitCode = 3;
    await client.createContainer(name, body);

    await expect(client.waitContainer(name)).resolves.toBe(3);
  });

  it.each([
    { label: 'a normal call', ms: 10_000, call: () => 'GET /_ping', act: () => client.ping() },
    {
      label: 'a stop',
      ms: 45_000,
      call: () => `POST /containers/${name}/stop`,
      act: () => client.stopContainer(name),
    },
    {
      label: 'a pull',
      ms: 900_000,
      call: () => 'POST /images/create',
      act: () => client.pullImage(IMAGE, new AbortController().signal),
    },
  ])('should give up on $label after $ms ms', async function ({ ms, call, act }) {
    const timeout: MockInstance = vi
      .spyOn(AbortSignal, 'timeout')
      .mockReturnValue(AbortSignal.abort());

    await expect(act()).rejects.toMatchObject({
      message: `Docker ${call()} failed: no answer within ${ms}ms`,
    });

    expect(timeout).toHaveBeenCalledExactlyOnceWith(ms);
  });

  it('should keep the request body out of its errors', async function () {
    docker.intercept = () => ({ status: 500, body: { message: 'broken' } });

    const refused: unknown = await failureOf(client.createContainer(name, body));

    vi.spyOn(AbortSignal, 'timeout').mockReturnValue(AbortSignal.abort());

    const unanswered: unknown = await failureOf(client.createContainer(name, body));

    for (const err of [refused, unanswered]) {
      const properties: string = JSON.stringify(err, Object.getOwnPropertyNames(err));

      expect(err).toBeInstanceOf(DockerError);
      expect(err).not.toHaveProperty('cause');
      expect(properties).not.toContain(SECRET);
    }
  });

  describe('images', function () {
    it('should pull an image that is missing', async function () {
      await expect(client.hasImage(IMAGE)).resolves.toBe(false);
      await client.pullImage(IMAGE, new AbortController().signal);
      await expect(client.hasImage(IMAGE)).resolves.toBe(true);
    });

    it('should stop a pull that is streaming, and say so', async function () {
      const stop: AbortController = new AbortController();

      docker.pullEnds = false;

      const pull: Promise<void> = client.pullImage(IMAGE, stop.signal);

      await vi.waitFor(() => expect(docker.images.has(IMAGE)).toBe(true), { interval: 1 });
      stop.abort();

      await expect(pull).rejects.toMatchObject({
        message: 'Docker POST /images/create failed: stopped before it finished',
      });
    });

    it.each([
      {
        label: 'answers 200 with an error inside',
        answer: { status: 200, body: '{"status":"Pulling"}\r\n{"error":"denied"}\r\n' },
        message: `Docker POST /images/create failed: ${IMAGE}: denied`,
      },
      {
        label: 'is refused',
        answer: { status: 404, body: { message: 'manifest unknown' } },
        message: 'Docker POST /images/create failed: 404 manifest unknown',
      },
      {
        label: 'is cut off',
        answer: { status: 200, body: '{"status":"Pull' },
        // NOTE: the rest is Node's JSON error, whose text changes with its version.
        message: /^Docker POST \/images\/create failed: /,
      },
    ])('should reject a pull that $label', async function ({ answer, message }) {
      docker.intercept = () => answer;

      await expect(client.pullImage(IMAGE, new AbortController().signal)).rejects.toThrow(message);
    });
  });
});
