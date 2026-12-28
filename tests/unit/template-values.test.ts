import { loadJobTemplate, TemplateValues } from '../../src/integrations/k8s/k8s.template';
import { templateValuesFor } from '../../src/runner/template-values';
import { JobsRepository } from '../../src/integrations/k8s/k8s.jobs';
import { StationRequested } from '../../src/runner/station.message';
import { BatchV1Api, V1EnvVar } from '@kubernetes/client-node';
import { join } from 'path';

const AGENT_TEMPLATE: string = join(__dirname, '../fixtures/agent-job-template.yaml');
// As forge-api publishes it.
const request = {
  run_id: '01B4C53D-FCDE-4937-B34E-A3CAC43F9B52',
  ticket_id: '1ada0b4d-bd28-4587-92ac-ac08892f5c19',
  ticket_key: 'GM-1',
  station: 'plan',
  agent_type: 'plan',
  attempt: 1,
  repositories: ['acme/orders'],
  organization: 'acme',
};

describe('templateValuesFor', function () {
  const REQUEST_TIMEOUT_MS: number = 10_000;

  it("should take the run, the ticket's id and the agent type from the request", function () {
    expect(templateValuesFor(request, 'claude-opus-5-5')).toEqual({
      runId: '01b4c53d-fcde-4937-b34e-a3cac43f9b52',
      agentType: 'plan',
      model: 'claude-opus-5-5',
      ticketId: '1ada0b4d-bd28-4587-92ac-ac08892f5c19',
      githubOrg: 'acme',
      runCode: '',
      mcpCode: '',
    });
  });

  it('should take the run code of a run on a plan', function () {
    const runCode: string = 'ab12'.repeat(16);
    const planRequest: StationRequested = { ...request, run_code: runCode };
    const values: TemplateValues = templateValuesFor(planRequest, 'claude-opus-5-5');

    expect(values).toEqual({
      runId: '01b4c53d-fcde-4937-b34e-a3cac43f9b52',
      agentType: 'plan',
      model: 'claude-opus-5-5',
      ticketId: '1ada0b4d-bd28-4587-92ac-ac08892f5c19',
      githubOrg: 'acme',
      runCode,
      mcpCode: '',
    });
  });

  it('should take the MCP code, and leave the run code empty', function () {
    const mcpCode: string = 'cd34'.repeat(16);
    const mcpRequest: StationRequested = { ...request, mcp_code: mcpCode };
    const values: TemplateValues = templateValuesFor(mcpRequest, 'claude-opus-5-5');

    expect(values).toEqual({
      runId: '01b4c53d-fcde-4937-b34e-a3cac43f9b52',
      agentType: 'plan',
      model: 'claude-opus-5-5',
      ticketId: '1ada0b4d-bd28-4587-92ac-ac08892f5c19',
      githubOrg: 'acme',
      runCode: '',
      mcpCode,
    });
  });

  it("should take the request's organization, in lower case", function () {
    const values = templateValuesFor(
      { ...request, organization: 'Grey-Mother' },
      'claude-opus-5-5',
    );

    expect(values.githubOrg).toBe('grey-mother');
  });

  it("should build a Job from the agent chart's template that Kubernetes can run", function () {
    const jobs = new JobsRepository(
      {} as BatchV1Api,
      'grey-mother',
      'runner-controller',
      'forge',
      REQUEST_TIMEOUT_MS,
      (values) => loadJobTemplate(AGENT_TEMPLATE, values),
    );
    const job = jobs.buildWorkerJob({
      name: 'gm-1-plan-1-0a1b2c3d',
      template: templateValuesFor(request, 'claude-opus-5-5'),
      labels: { 'forge/run-id': '01b4c53d-fcde-4937-b34e-a3cac43f9b52' },
      ttlSecondsAfterFinished: 3600,
    });
    const pod = job.spec?.template.spec;
    const value = (env: V1EnvVar[] | undefined, name: string) =>
      env?.find((entry) => entry.name === name)?.value;

    expect(job.metadata?.name).toBe('gm-1-plan-1-0a1b2c3d');
    expect(job.metadata?.labels).toMatchObject({
      'run-id': '01b4c53d-fcde-4937-b34e-a3cac43f9b52',
      'agent-type': 'plan',
      'forge/managed-by': 'runner-controller',
    });
    // Every container has an image: none was added for the run.
    expect(pod?.containers.map(({ name, image }) => [name, Boolean(image)])).toEqual([
      ['agent', true],
    ]);
    expect(pod?.initContainers?.map(({ name, image }) => [name, Boolean(image)])).toEqual([
      ['prepare', true],
    ]);
    expect(value(pod?.containers[0].env, 'RUN_ID')).toBe('01b4c53d-fcde-4937-b34e-a3cac43f9b52');
    expect(value(pod?.containers[0].env, 'TICKET_ID')).toBe('1ada0b4d-bd28-4587-92ac-ac08892f5c19');
    expect(value(pod?.containers[0].env, 'AGENT_TYPE')).toBe('plan');
    expect(value(pod?.containers[0].env, 'LLM_MODEL')).toBe('claude-opus-5-5');
    expect(JSON.stringify(job)).not.toMatch(/__[A-Z_]+__/);
  });
});
