import {
  fillJobTemplate,
  loadJobTemplate,
  readDefaultModel,
  TemplateValueError,
  TemplateValues,
} from '../../src/integrations/k8s/k8s.template';
import { mkdtempSync, writeFileSync } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';

function write(content: string): string {
  const path: string = join(mkdtempSync(join(tmpdir(), 'job-template-')), 'job.yaml');
  writeFileSync(path, content);

  return path;
}

describe('loadJobTemplate', function () {
  it('should load the local template', function () {
    const template = loadJobTemplate(join(__dirname, '../../local/worker-job-template.yaml'));

    expect(template.kind).toBe('Job');
    expect(template.spec?.template.spec?.containers[0].name).toBe('worker');
  });

  it('should reject a manifest that is not a batch/v1 Job', function () {
    const path: string = write('apiVersion: v1\nkind: Pod\nspec: {}\n');

    expect(() => loadJobTemplate(path)).toThrow('must be a batch/v1 Job');
  });

  it('should reject a Job without a pod spec', function () {
    const path: string = write('apiVersion: batch/v1\nkind: Job\nspec: {}\n');

    expect(() => loadJobTemplate(path)).toThrow('has no spec.template.spec');
  });

  it('should fail on a missing file', function () {
    expect(() => loadJobTemplate('/nonexistent/job.yaml')).toThrow('Cannot read');
  });

  it('should reject a placeholder it does not know, as startup reads it', function () {
    const path: string = write(
      'apiVersion: batch/v1\nkind: Job\nmetadata:\n  name: __RUN_ID__\n  labels: { repo: __REPO__ }\n' +
        'spec:\n  template:\n    spec:\n      containers: []\n',
    );

    expect(() => loadJobTemplate(path)).toThrow('placeholder that is not known: __REPO__');
  });
});

const AGENT_TEMPLATE: string = join(__dirname, '../fixtures/agent-job-template.yaml');
const VALUES: TemplateValues = {
  runId: '3f1c2a9e-7b4d-4e0a-9c61-2d8f5b7a1e44',
  agentType: 'code',
  model: 'anthropic/claude-opus-5-5',
  ticketId: '9b2e6c1d-0a3f-4c8b-8e7d-5f4a2b1c9d07',
  githubOrg: 'grey-mother',
  runCode: '',
  mcpCode: '',
};

describe('fillJobTemplate', function () {
  const RUN_CODE: string = 'ab12'.repeat(16);
  const MCP_CODE: string = 'cd34'.repeat(16);

  it('should replace every occurrence of the placeholders', function () {
    const text: string =
      'a: __RUN_ID__\nb: __RUN_ID__-input\nc: __AGENT_TYPE__\nd: "__MODEL__"\ne: "__TICKET_ID__"\n' +
      'f: github-app-__GITHUB_ORG__\ng: agent-__AGENT_TYPE__-__GITHUB_ORG__\n';

    expect(fillJobTemplate(text, VALUES)).toBe(
      `a: ${VALUES.runId}\nb: ${VALUES.runId}-input\nc: code\nd: "${VALUES.model}"\ne: "${VALUES.ticketId}"\n` +
        'f: github-app-grey-mother\ng: agent-code-grey-mother\n',
    );
  });

  it('should leave a template without placeholders as it is', function () {
    expect(fillJobTemplate('kind: Job\n', VALUES)).toBe('kind: Job\n');
  });

  it('should accept an empty ticket id, for a run without a ticket', function () {
    expect(fillJobTemplate('t: "__TICKET_ID__"', { ...VALUES, ticketId: '' })).toBe('t: ""');
  });

  const ALL: string =
    'a: __RUN_ID__\nb: __AGENT_TYPE__\nc: "__MODEL__"\nd: "__TICKET_ID__"\ne: github-app-__GITHUB_ORG__\n';

  it.each<[string, Partial<TemplateValues>, string]>([
    ['a run id with a capital', { runId: 'Run-1' }, '__RUN_ID__'],
    ['a run id over 63 characters', { runId: 'a'.repeat(64) }, '__RUN_ID__'],
    ['a run id that ends with a dash', { runId: 'run-1-' }, '__RUN_ID__'],
    ['a run id that YAML reads as a number', { runId: '123' }, '__RUN_ID__'],
    ['a run id that YAML reads as a hex number', { runId: '0x1f' }, '__RUN_ID__'],
    ['an agent type that adds a YAML key', { agentType: 'code\nx: y' }, '__AGENT_TYPE__'],
    ['an agent type that ends with a dash', { agentType: 'code-' }, '__AGENT_TYPE__'],
    ['an agent type over 57 characters', { agentType: 'a'.repeat(58) }, '__AGENT_TYPE__'],
    ['an agent type that YAML reads as a boolean', { agentType: 'true' }, '__AGENT_TYPE__'],
    ['an agent type that YAML reads as null', { agentType: 'null' }, '__AGENT_TYPE__'],
    ['an empty model', { model: '' }, '__MODEL__'],
    ['a model that closes its quotes', { model: 'm", name: "x' }, '__MODEL__'],
    ['a ticket id with a space', { ticketId: 'GM 42' }, '__TICKET_ID__'],
    ['an empty organization', { githubOrg: '' }, '__GITHUB_ORG__'],
    ['an organization with a capital', { githubOrg: 'Grey-Mother' }, '__GITHUB_ORG__'],
    ['an organization that ends with a dash', { githubOrg: 'grey-' }, '__GITHUB_ORG__'],
    ['an organization that starts with a dash', { githubOrg: '-grey' }, '__GITHUB_ORG__'],
    ['an organization over 39 characters', { githubOrg: 'a'.repeat(40) }, '__GITHUB_ORG__'],
    ['an organization with a dot', { githubOrg: 'grey.mother' }, '__GITHUB_ORG__'],
    ['an organization that adds a YAML key', { githubOrg: 'grey\nx: y' }, '__GITHUB_ORG__'],
  ])('should reject %s', function (_name, bad, token) {
    expect(() => fillJobTemplate(ALL, { ...VALUES, ...bad })).toThrow(`Cannot fill ${token}`);
  });

  it('should accept the longest values Kubernetes takes', function () {
    const runId: string = `${'a'.repeat(62)}1`;
    const agentType: string = `${'a'.repeat(56)}1`;

    expect(
      fillJobTemplate('a: __RUN_ID__\nb: agent-__AGENT_TYPE__\n', { ...VALUES, runId, agentType }),
    ).toBe(`a: ${runId}\nb: agent-${agentType}\n`);
    expect(`agent-${agentType}`).toHaveLength(63);
  });

  it('should accept the longest login GitHub gives', function () {
    const githubOrg: string = `${'a'.repeat(38)}1`;

    expect(fillJobTemplate('s: github-app-__GITHUB_ORG__\n', { ...VALUES, githubOrg })).toBe(
      `s: github-app-${githubOrg}\n`,
    );
  });

  it.each(['123', 'true', 'null'])(
    'should accept the login %s, which the template never writes alone',
    function (githubOrg) {
      expect(fillJobTemplate('s: github-app-__GITHUB_ORG__\n', { ...VALUES, githubOrg })).toBe(
        `s: github-app-${githubOrg}\n`,
      );
    },
  );

  it('should not check a value whose placeholder the template does not have', function () {
    const unused: TemplateValues = {
      runId: 'Bad Id',
      agentType: '',
      model: '',
      ticketId: 'x y',
      githubOrg: 'Bad Org',
      runCode: '',
      mcpCode: '',
    };

    expect(fillJobTemplate('kind: Job\n', unused)).toBe('kind: Job\n');
    // No default-model file, and a template that names no model: only the run id is looked at.
    expect(fillJobTemplate('a: __RUN_ID__\n', { ...VALUES, model: '' })).toBe(
      `a: ${VALUES.runId}\n`,
    );
  });

  it('should say whose value is wrong, and never the value', function () {
    let thrown: unknown;

    try {
      fillJobTemplate(ALL, { ...VALUES, model: 'secret value' });
    } catch (err) {
      thrown = err;
    }

    expect(thrown).toBeInstanceOf(TemplateValueError);
    expect((thrown as TemplateValueError).value).toBe('model');
    expect((thrown as TemplateValueError).message).not.toContain('secret value');
  });

  it.each([
    { label: 'the code of a run on a plan', runCode: RUN_CODE },
    { label: 'nothing for a LiteLLM run', runCode: '' },
  ])('should fill the run code with $label', function ({ runCode }) {
    const text: string = fillJobTemplate('c: "__RUN_CODE__"', { ...VALUES, runCode });

    expect(text).toBe(`c: "${runCode}"`);
  });

  it.each([
    { label: 'too short', runCode: 'ab12' },
    { label: 'not hex', runCode: 'xyz9'.repeat(16) },
  ])('should refuse a run code that is $label, without printing it', function ({ runCode }) {
    const values: TemplateValues = { ...VALUES, runCode };
    const error: TemplateValueError = new TemplateValueError(
      'runCode',
      '__RUN_CODE__',
      '64 lower-case hex characters, or empty',
    );

    expect(() => fillJobTemplate('c: "__RUN_CODE__"', values)).toThrow(error);
  });

  it('should refuse a run code when the template has no place for it, without printing it', function () {
    const values: TemplateValues = { ...VALUES, runCode: RUN_CODE };
    const error: Error = new Error(
      'The worker Job template has no __RUN_CODE__, so a run on a plan cannot start',
    );

    expect(() => fillJobTemplate('a: __RUN_ID__\n', values)).toThrow(error);
  });

  it.each([
    { label: 'the code of a run that has one', mcpCode: MCP_CODE },
    { label: 'nothing for a run without one', mcpCode: '' },
  ])('should fill the MCP code with $label', function ({ mcpCode }) {
    const text: string = fillJobTemplate('c: "__MCP_CODE__"', { ...VALUES, mcpCode });

    expect(text).toBe(`c: "${mcpCode}"`);
  });

  it.each([
    { label: 'too short', mcpCode: 'cd34' },
    { label: 'not hex', mcpCode: 'xyz9'.repeat(16) },
  ])('should refuse an MCP code that is $label, without printing it', function ({ mcpCode }) {
    const values: TemplateValues = { ...VALUES, mcpCode };
    const error: TemplateValueError = new TemplateValueError(
      'mcpCode',
      '__MCP_CODE__',
      '64 lower-case hex characters, or empty',
    );

    expect(() => fillJobTemplate('c: "__MCP_CODE__"', values)).toThrow(error);
  });

  it('should leave out an MCP code when the template has no place for it', function () {
    const template: string = 'a: __RUN_ID__\nc: "__RUN_CODE__"\n';
    const withCode: string = fillJobTemplate(template, { ...VALUES, mcpCode: MCP_CODE });
    const withoutCode: string = fillJobTemplate(template, VALUES);

    expect(withCode).toBe(withoutCode);
  });

  it('should paste a value that looks like a placeholder as it is', function () {
    const text: string = 'm: "__MODEL__"\nt: "__TICKET_ID__"\n';

    expect(fillJobTemplate(text, { ...VALUES, model: 'm__TICKET_ID__' })).toBe(
      `m: "m__TICKET_ID__"\nt: "${VALUES.ticketId}"\n`,
    );
    expect(fillJobTemplate(text, { ...VALUES, model: 'm__X__' })).toBe(
      `m: "m__X__"\nt: "${VALUES.ticketId}"\n`,
    );
  });

  it('should fill two placeholders that touch', function () {
    expect(fillJobTemplate('a: "__RUN_ID____MODEL__"', VALUES)).toBe(
      `a: "${VALUES.runId}${VALUES.model}"`,
    );
  });

  it('should reject a placeholder it does not know', function () {
    expect(() => fillJobTemplate('a: __RUN_ID__\nb: __REPO__\n', VALUES)).toThrow(
      'placeholder that is not known: __REPO__',
    );
  });
});

describe("loadJobTemplate with a run's values", function () {
  it("should fill the agent chart's template", function () {
    const template = loadJobTemplate(AGENT_TEMPLATE, VALUES);
    const pod = template.spec?.template.spec;
    const env = (container?: { env?: { name: string; value?: string }[] }) =>
      Object.fromEntries((container?.env ?? []).map(({ name, value }) => [name, value]));

    expect(JSON.stringify(template)).not.toMatch(/__[A-Z_]+__/);
    expect(template.metadata?.labels).toMatchObject({
      'run-id': VALUES.runId,
      'agent-type': 'code',
    });
    expect(template.metadata?.annotations).toEqual({ 'ticket-id': VALUES.ticketId });
    expect(pod?.initContainers?.map(({ name }) => name)).toEqual(['prepare']);
    expect(pod?.containers.map(({ name }) => name)).toEqual(['agent']);
    expect(env(pod?.initContainers?.[0])).toMatchObject({
      AGENT_TYPE: 'code',
      RUN_ID: VALUES.runId,
      TICKET_ID: VALUES.ticketId,
      FORGE_API_URL: 'http://forge:3000',
    });
    expect(env(pod?.containers[0])).toMatchObject({
      AGENT_TYPE: 'code',
      RUN_ID: VALUES.runId,
      TICKET_ID: VALUES.ticketId,
      LLM_MODEL: VALUES.model,
    });
  });

  it('should fill a template without __GITHUB_ORG__ for a run that names no organization', function () {
    const template = loadJobTemplate(AGENT_TEMPLATE, { ...VALUES, githubOrg: '' });

    expect(JSON.stringify(template)).not.toMatch(/__[A-Z_]+__/);
  });

  it("should name the organization's own Secret and ConfigMaps in a template that asks for them", function () {
    const path: string = write(
      'apiVersion: batch/v1\nkind: Job\nmetadata:\n  name: __RUN_ID__\nspec:\n  template:\n    spec:\n' +
        '      volumes:\n' +
        '        - name: github-app\n          secret: { secretName: github-app-__GITHUB_ORG__ }\n' +
        '        - name: org-config\n          configMap: { name: agent-__AGENT_TYPE__-__GITHUB_ORG__, optional: true }\n' +
        '      containers:\n        - name: agent\n          image: agent:1\n' +
        '          envFrom:\n            - secretRef: { name: agent-env-__GITHUB_ORG__, optional: true }\n',
    );
    const pod = loadJobTemplate(path, VALUES).spec?.template.spec;

    expect(pod?.volumes?.[0].secret?.secretName).toBe('github-app-grey-mother');
    expect(pod?.volumes?.[1].configMap?.name).toBe('agent-code-grey-mother');
    expect(pod?.containers[0].envFrom?.[0].secretRef?.name).toBe('agent-env-grey-mother');
  });

  it('should not fill such a template for a run that names no organization', function () {
    const path: string = write(
      'apiVersion: batch/v1\nkind: Job\nmetadata:\n  name: __RUN_ID__\nspec:\n  template:\n    spec:\n' +
        '      volumes:\n        - name: github-app\n          secret: { secretName: github-app-__GITHUB_ORG__ }\n' +
        '      containers: []\n',
    );

    expect(() => loadJobTemplate(path, { ...VALUES, githubOrg: '' })).toThrow(
      'Cannot fill __GITHUB_ORG__',
    );
  });

  it('should read the template as it is without values, placeholders included', function () {
    expect(loadJobTemplate(AGENT_TEMPLATE).metadata?.name).toBe('__RUN_ID__');
  });

  it.each([
    { placeholder: '__RUN_CODE__', values: { runCode: 'ab12'.repeat(16) } },
    { placeholder: '__MCP_CODE__', values: { mcpCode: 'cd34'.repeat(16) } },
  ])(
    'should give only the line when the YAML breaks next to $placeholder once filled in',
    function ({ placeholder, values }) {
      const path: string = write(`x__TICKET_ID__: "${placeholder}"\nx: 1\n`);
      const filled: TemplateValues = { ...VALUES, ticketId: '', ...values };
      const error: Error = new Error(
        `The worker Job template at '${path}' is not valid YAML once filled in (line 2)`,
      );

      expect(() => loadJobTemplate(path, filled)).toThrow(error);
      expect(() => loadJobTemplate(path, filled)).not.toThrow(
        expect.objectContaining({ cause: expect.anything() }),
      );
    },
  );

  it('should say which value is wrong, not that the template cannot be read', function () {
    expect(() => loadJobTemplate(AGENT_TEMPLATE, { ...VALUES, model: '' })).toThrow(
      'Cannot fill __MODEL__',
    );
  });
});

describe('readDefaultModel', function () {
  it('should read the default-model file next to the template, trimmed', function () {
    const path: string = write('kind: Job\n');

    writeFileSync(join(path, '../default-model'), 'claude-opus-5-5\n');

    expect(readDefaultModel(path)).toBe('claude-opus-5-5');
  });

  it('should be empty when there is no such file', function () {
    expect(readDefaultModel(write('kind: Job\n'))).toBe('');
  });
});
