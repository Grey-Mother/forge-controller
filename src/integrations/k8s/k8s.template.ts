import { loadYaml, V1Job } from '@kubernetes/client-node';
import { readFileSync } from 'fs';
import { dirname, join } from 'path';

/**
 * What a run fills into the Job template. The template belongs to the agent project, which
 * publishes it with four text placeholders (its docs/job-template.md is the contract):
 * __RUN_ID__, __AGENT_TYPE__, __MODEL__ and __TICKET_ID__.
 */
export interface TemplateValues {
  runId: string;
  agentType: string;
  model: string;
  // The ticket's id as forge-api knows it (a UUID), not its key. Empty for a run without a ticket.
  ticketId: string;
}

interface Placeholder {
  token: string;
  value: keyof TemplateValues;
  // What the contract allows. Nothing that passes can change the structure of the YAML.
  pattern: RegExp;
  allowed: string;
}

const PLACEHOLDERS: readonly Placeholder[] = [
  {
    token: '__RUN_ID__',
    value: 'runId',
    pattern: /^[a-z0-9][a-z0-9-]{0,62}$/,
    allowed: 'lower-case letters, digits and dashes, at most 63 characters',
  },
  {
    token: '__AGENT_TYPE__',
    value: 'agentType',
    pattern: /^[a-z][a-z0-9-]*$/,
    allowed: 'lower-case letters, digits and dashes, starting with a letter',
  },
  {
    token: '__MODEL__',
    value: 'model',
    pattern: /^[A-Za-z0-9][A-Za-z0-9._:/@-]*$/,
    allowed: "letters, digits, '.', '_', ':', '/', '@' and '-'",
  },
  {
    token: '__TICKET_ID__',
    value: 'ticketId',
    pattern: /^([A-Za-z0-9][A-Za-z0-9._-]{0,62})?$/,
    allowed: "letters, digits, '.', '_' and '-', at most 63 characters, or empty",
  },
];

const ANY_PLACEHOLDER: RegExp = /__[A-Z][A-Z0-9_]*__/;

// The key of the template's ConfigMap that holds the model a run uses when its request names none.
const DEFAULT_MODEL_KEY: string = 'default-model';

/**
 * Replaces the template's placeholders with a run's values. The values are pasted into YAML as
 * text, so each is checked against the contract first. A placeholder this code does not know is
 * an error: the Job would otherwise start with the placeholder's name as a value.
 */
export function fillJobTemplate(text: string, values: TemplateValues): string {
  let filled: string = text;

  for (const { token, value, pattern, allowed } of PLACEHOLDERS) {
    if (!pattern.test(values[value]))
      throw new Error(`Cannot fill ${token} of the worker Job template: must be ${allowed}`);

    filled = filled.replaceAll(token, values[value]);
  }

  const unknown: RegExpExecArray | null = ANY_PLACEHOLDER.exec(filled);

  if (unknown)
    throw new Error(`The worker Job template has a placeholder that is not known: ${unknown[0]}`);

  return filled;
}

/**
 * Reads the worker Job template: a batch/v1 Job manifest, mounted from a ConfigMap in the cluster
 * (K8S_JOB_TEMPLATE_PATH). It is the base of every worker Job; JobsRepository.buildWorkerJob
 * overrides the per-run and safety fields on top. Read for every Job, so a ConfigMap edit applies
 * to the next run once kubelet refreshes the mount (about a minute; not with a subPath mount).
 * Startup also reads it once, so a bad template at deploy time stops the process.
 *
 * With `values`, the template's placeholders are filled in first. Without them the template is
 * read as it is, placeholders included: enough to check that it is a Job.
 */
export function loadJobTemplate(path: string, values?: TemplateValues): V1Job {
  let text: string;

  try {
    text = readFileSync(path, 'utf8');
  } catch (err) {
    throw new Error(`Cannot read the worker Job template at '${path}'`, { cause: err });
  }

  // Not inside the try below: its own message says which value or placeholder is wrong.
  if (values) text = fillJobTemplate(text, values);

  let template: V1Job;

  try {
    template = loadYaml<V1Job>(text);
  } catch (err) {
    throw new Error(`Cannot read the worker Job template at '${path}'`, { cause: err });
  }

  if (template?.apiVersion !== 'batch/v1' || template.kind !== 'Job')
    throw new Error(`The worker Job template at '${path}' must be a batch/v1 Job`);

  if (!template.spec?.template?.spec)
    throw new Error(`The worker Job template at '${path}' has no spec.template.spec`);

  return template;
}

/**
 * The model for a run whose request names none: the key `default-model` of the template's
 * ConfigMap, which is mounted as a file next to the template. Empty when the file is missing or
 * empty; a template with a __MODEL__ placeholder then cannot be filled. Read for every Job, like
 * the template.
 */
export function readDefaultModel(templatePath: string): string {
  try {
    return readFileSync(join(dirname(templatePath), DEFAULT_MODEL_KEY), 'utf8').trim();
  } catch {
    return '';
  }
}
