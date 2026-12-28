import { TemplateValues } from '../integrations/k8s/k8s.template';
import { StationRequested } from './station.message';
import { Common } from '../helpers/constants';

/**
 * The values a station request fills into the worker Job template. A request names no model, so
 * the caller gives one: the template's default (readDefaultModel).
 */
export function templateValuesFor(
  {
    run_id: runId,
    ticket_id: ticketId,
    agent_type: agentType,
    organization,
    run_code: runCode = Common.EMPTY_STRING,
    mcp_code: mcpCode = Common.EMPTY_STRING,
  }: StationRequested,
  model: string,
): TemplateValues {
  const values: TemplateValues = {
    // The template allows no capitals in a run id, and a UUID means the same in either case.
    runId: runId.toLowerCase(),
    agentType,
    model,
    // The ticket's id, not its key: the agent asks forge-api for its run by this id.
    ticketId,
    // Lower case, as the names of the organization's Secrets and ConfigMaps are.
    githubOrg: organization.toLowerCase(),
    runCode,
    mcpCode,
  };

  return values;
}
