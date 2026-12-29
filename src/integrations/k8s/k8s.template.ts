import { loadYaml, V1Job } from '@kubernetes/client-node';
import { WorkerJob } from '../../helpers/constants';
import { readFileSync } from 'fs';
import { dirname, join } from 'path';

/**
 * What a run fills into the Job template. The template belongs to the agent project, which
 * publishes it with seven text placeholders (its docs/job-template.md is the contract):
 * __RUN_ID__, __AGENT_TYPE__, __MODEL__, __TICKET_ID__, __GITHUB_ORG__, __RUN_CODE__ and
 * __MCP_CODE__.
 */
export interface TemplateValues {
  runId: string;
  agentType: string;
  model: string;
  // The ticket's id as forge-api knows it (a UUID), not its key. Empty for a run without a ticket.
  ticketId: string;
  // The GitHub organization the run's ticket belongs to: its login in lower case. Empty only for a
  // debug-route request that names none, which then fills only a template without __GITHUB_ORG__.
  githubOrg: string;
  // NOTE: empty for a LiteLLM run.
  runCode: string;
  // NOTE: empty for a run without a code, which then has no MCP servers from forge.
  mcpCode: string;
}

interface Placeholder {
  token: string;
  value: keyof TemplateValues;
  // What the contract allows, and no more than Kubernetes accepts where the template puts the
  // value. Nothing that passes can change the structure of the YAML.
  pattern: RegExp;
  allowed: string;
  // The template writes the value without quotes (a label value, a name), so YAML decides its
  // type: it must also read as text there.
  plain?: boolean;
}

const RUN_ID: Placeholder = {
  token: '__RUN_ID__',
  value: 'runId',
  // The Job's name and a label value: it ends with a letter or digit, at most 63 characters.
  pattern: /^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$/,
  allowed:
    'lower-case letters, digits and dashes, starting and ending with a letter or digit, at most 63 characters',
  plain: true,
};

const AGENT_TYPE: Placeholder = {
  token: '__AGENT_TYPE__',
  value: 'agentType',
  // A label value, and part of the ConfigMap name agent-<type>: 57 characters keep that name
  // within 63.
  pattern: /^[a-z]([a-z0-9-]{0,55}[a-z0-9])?$/,
  allowed:
    'lower-case letters, digits and dashes, starting with a letter and ending with a letter or digit, at most 57 characters',
  plain: true,
};

const GITHUB_ORG: Placeholder = {
  token: '__GITHUB_ORG__',
  value: 'githubOrg',
  // A GitHub login in lower case, at most 39 characters. It names the organization's own Secrets
  // and ConfigMaps after a prefix the template fixes (github-app-<org>), so a run can mount no
  // other. Not empty: a name that ends with the prefix's dash would be no organization's.
  // Not plain: 123 and true are logins GitHub allows, so the template quotes it where it stands
  // alone.
  pattern: /^[a-z0-9]([a-z0-9-]{0,37}[a-z0-9])?$/,
  allowed:
    'a GitHub login in lower case: letters, digits and dashes, starting and ending with a letter or digit, at most 39 characters',
};

const RUN_CODE: Placeholder = {
  token: '__RUN_CODE__',
  value: 'runCode',
  pattern: /^([0-9a-f]{64})?$/,
  allowed: `${WorkerJob.RUN_CODE_RULE}, or empty`,
};

const MCP_CODE: Placeholder = {
  token: '__MCP_CODE__',
  value: 'mcpCode',
  pattern: /^([0-9a-f]{64})?$/,
  allowed: `${WorkerJob.RUN_CODE_RULE}, or empty`,
};

const PLACEHOLDERS: readonly Placeholder[] = [
  RUN_ID,
  AGENT_TYPE,
  GITHUB_ORG,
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
  RUN_CODE,
  MCP_CODE,
];

const BY_TOKEN: ReadonlyMap<string, Placeholder> = new Map(
  PLACEHOLDERS.map((placeholder) => [placeholder.token, placeholder]),
);

// Every placeholder in a text. The known tokens come first: where two touch (__RUN_ID____MODEL__),
// the general form alone would read them as one unknown name.
const ANY_PLACEHOLDER: RegExp = new RegExp(
  [...BY_TOKEN.keys(), '__[A-Z][A-Z0-9_]*__'].join('|'),
  'g',
);

const NOT_TEXT: string = 'and not a word or number that YAML reads as something other than text';

// The key of the template's ConfigMap that holds the model a run uses when its request names none.
const DEFAULT_MODEL_KEY: string = 'default-model';

/**
 * A run's value that its placeholder does not allow: the fault of whoever gave the value, not of
 * the template. The message names the placeholder and the rule, never the value.
 */
export class TemplateValueError extends Error {
  constructor(
    readonly value: keyof TemplateValues,
    token: string,
    allowed: string,
  ) {
    super(`Cannot fill ${token} of the worker Job template: must be ${allowed}`);
    this.name = 'TemplateValueError';
  }
}

// Unquoted, `agent-type: true` is a boolean and `run-id: 123` a number, and Kubernetes rejects
// both as label values. Asked of the parser that reads the template, so the two cannot disagree.
function readsAsText(value: string): boolean {
  try {
    return loadYaml<{ v: unknown }>(`v: ${value}`).v === value;
  } catch {
    return false;
  }
}

function allows({ pattern, plain }: Placeholder, value: string): boolean {
  return pattern.test(value) && (!plain || readsAsText(value));
}

function rule({ allowed, plain }: Placeholder): string {
  return plain ? `${allowed}, ${NOT_TEXT}` : allowed;
}

// What __AGENT_TYPE__ takes. The station message's schema uses the same check, so a message that
// parses cannot fail here later.
export const AGENT_TYPE_RULE: string = rule(AGENT_TYPE);

export function isAgentType(value: string): boolean {
  return allows(AGENT_TYPE, value);
}

// What __GITHUB_ORG__ takes, for the station message's schema, as AGENT_TYPE_RULE is.
export const GITHUB_ORG_RULE: string = rule(GITHUB_ORG);

export function isGithubOrg(value: string): boolean {
  return allows(GITHUB_ORG, value);
}

/**
 * The placeholders a template uses. One this code does not know is an error: the Job would
 * otherwise start with the placeholder's name as a value.
 */
function placeholdersIn(text: string): Placeholder[] {
  const used: Set<Placeholder> = new Set();

  for (const [token] of text.matchAll(ANY_PLACEHOLDER)) {
    const placeholder: Placeholder | undefined = BY_TOKEN.get(token);

    if (!placeholder)
      throw new Error(`The worker Job template has a placeholder that is not known: ${token}`);

    used.add(placeholder);
  }

  return [...used];
}

// NOTE: without its code, a run on a plan would spend on LiteLLM unnoticed.
function assertPlaceForRunCode(used: Placeholder[], { runCode }: TemplateValues): void {
  if (runCode && !used.includes(RUN_CODE))
    throw new Error(
      `The worker Job template has no ${RUN_CODE.token}, so a run on a plan cannot start`,
    );
}

/**
 * Replaces the template's placeholders with a run's values. The values are pasted into YAML as
 * text, so each one the template uses is checked first; a value for a placeholder the template
 * does not have is not looked at, so a template without placeholders is used as it is. A run code
 * is the exception: a template with no place for it is an error.
 */
export function fillJobTemplate(text: string, values: TemplateValues): string {
  const used: Placeholder[] = placeholdersIn(text);

  assertPlaceForRunCode(used, values);

  for (const placeholder of used) {
    if (!allows(placeholder, values[placeholder.value]))
      throw new TemplateValueError(placeholder.value, placeholder.token, rule(placeholder));
  }

  // One pass over the template's own text: a value that looks like a placeholder is pasted as it
  // is, never filled or reported in its turn.
  return text.replace(ANY_PLACEHOLDER, (token) => values[BY_TOKEN.get(token)!.value]);
}

function parseTemplate(path: string, text: string): V1Job {
  try {
    const template: V1Job = loadYaml<V1Job>(text);

    return template;
  } catch (err) {
    throw new Error(`Cannot read the worker Job template at '${path}'`, { cause: err });
  }
}

// NOTE: no cause: the parser's error holds the filled text, so the run's codes.
function parseFilledTemplate(path: string, text: string): V1Job {
  try {
    const template: V1Job = loadYaml<V1Job>(text);

    return template;
  } catch (err) {
    const line: string = errorLine(err);
    const message: string = `The worker Job template at '${path}' is not valid YAML once filled in${line}`;

    throw new Error(message);
  }
}

// The parser counts lines from 0.
function errorLine(err: unknown): string {
  const { mark } = Object(err);
  const line: string = typeof mark?.line === 'number' ? ` (line ${mark.line + 1})` : '';

  return line;
}

/**
 * Reads the worker Job template: a batch/v1 Job manifest, mounted from a ConfigMap in the cluster
 * (K8S_JOB_TEMPLATE_PATH). It is the base of every worker Job; JobsRepository.buildWorkerJob
 * overrides the per-run and safety fields on top. Read for every Job, so a ConfigMap edit applies
 * to the next run once kubelet refreshes the mount (about a minute; not with a subPath mount).
 * Startup also reads it once, so a bad template at deploy time stops the process.
 *
 * The template is parsed as it is, placeholders included, and with `values` once more with them
 * filled in. Without them that is enough to check that it is a Job and that it has no placeholder
 * this code cannot fill.
 */
export function loadJobTemplate(path: string, values?: TemplateValues): V1Job {
  let text: string;

  try {
    text = readFileSync(path, 'utf8');
  } catch (err) {
    throw new Error(`Cannot read the worker Job template at '${path}'`, { cause: err });
  }

  // Startup reads the template without values: an unknown placeholder stops the process then,
  // instead of failing every run later.
  if (!values) placeholdersIn(text);

  // NOTE: parsed unfilled first, so a syntax error quotes placeholders and never a run's codes.
  let template: V1Job = parseTemplate(path, text);

  if (values) template = parseFilledTemplate(path, fillJobTemplate(text, values));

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
