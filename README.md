<p align="center">
  <img src="https://raw.githubusercontent.com/koajs/koa/HEAD/docs/logo.png" alt="Koa Logo" width="480"/>
</p>

# forge-controller

The Factory runner controller. It reads `station.requested` from Kafka, checks the ticket, the
budget and the running worker Jobs, then creates a worker Job in Kubernetes. It also reads station
commands, and deletes the worker Job of a run that is stopped. See the design doc
"Factory — Runner Controller" for the full flow.

Without Kafka and Kubernetes, as in a homelab, it can [poll forge](#polling-forge) for runs and
[run the agents as Docker containers](#docker-backend) instead. Both are off by default.

Built on [koa-backend-template](https://github.com/EdgeGamingGG/koa-backend-template): typed env via
envalid, Pino logging, OpenAPI request validation, Prometheus metrics and graceful shutdown.

## Endpoints

- `GET /health`: Simple health endpoint
- `GET /metrics`: Prometheus metrics (provided by `prometheus-api-metrics`)

Debug routes, mounted only when `ENABLE_DEBUG_ROUTES=true` (local and staging). They act on the
`K8S_NAMESPACE` namespace directly and bypass the admission checks:

- `GET /v1/k8s/jobs?labelSelector=` · `GET /v1/k8s/jobs/:name` · `GET /v1/k8s/jobs/:name/pods`
- `GET /v1/k8s/running-count`: the capacity count (managed-by label, not Complete or Failed)
- `POST /v1/k8s/jobs`: create a worker Job
  (`{ name, agentType?, model?, ticketId?, githubOrg?, image?, command?, args?, env?, labels?, activeDeadlineSeconds? }`).
  The first five fill the [template's placeholders](#worker-job-template): `name` is also the run
  id, `model` defaults to the template's `default-model` and `ticketId` to empty. With the agent's
  template, `{ "name": "run-1", "agentType": "plan" }` is enough, plus `githubOrg` when the template
  has `__GITHUB_ORG__`; `image` and the fields after it
  are for a template with a `worker` container, like the local one. Answers
  `429` with `Retry-After` when `RUNNER_MAX_WORKERS` Jobs are already running. Label keys and
  values, env names, the image and the values of the placeholders the template has are checked
  first (`400`); if Kubernetes still rejects the Job, the worker Job template is at fault and the
  answer is a logged `500`.
- `GET /v1/k8s/capacity`: the capacity decision (`admitted`, `running`, `maxWorkers`, `blockedBy`)
- `DELETE /v1/k8s/jobs/:name`: delete a Job and its pods. Answers `204` once Kubernetes accepts the
  delete; the Job stays readable, terminating, until its pod is gone.
- `GET /v1/k8s/pods?labelSelector=` · `GET /v1/k8s/pods/:name`

## Kubernetes

The controller talks to the Kubernetes API through `src/integrations/k8s/`:

- `k8s.client.ts`: loads the pod's service account in the cluster (`K8S_IN_CLUSTER=true`) or your
  kubeconfig's current context locally. At startup it lists one pod in `K8S_NAMESPACE` and the
  controller will not start if that fails (API server unreachable, wrong RBAC or namespace).
  `/health` does not call the Kubernetes API; probing it on every call would load the API server
  and flood the logs during an outage.
- `k8s.jobs.ts`: create, get, list, delete and count running worker Jobs, plus the worker Job builder
  (one pod, never retried, no service-account token, TTL after finish; see below).
  `deleteRunning(runId)` deletes a run's running Jobs. It always selects on both the managed-by and
  the run-id label, so it never touches a Job the controller did not create. `listByTicket(ticketId)`
  lists a ticket's Jobs in the same way, by the managed-by and the ticket-id label. Every delete uses
  foreground propagation: the Job stays, terminating, until its pod is gone, and does not count as
  running meanwhile.
- `k8s.template.ts`: loads the worker Job template (see below).
- `k8s.pods.ts`: get and list pods (read-only).

## Concurrency

`src/runner/capacity.ts` holds the capacity check from the design. A Job is created only while the
running worker Jobs (managed-by label, not Complete or Failed) are below `RUNNER_MAX_WORKERS`.
Kubernetes is the count, so the controller keeps no state.

- `CapacityGate.check()`: one decision, `admitted` or blocked by `global`.
- `CapacityGate.waitForCapacity({ signal, heartbeat, heartbeatIntervalMs })`: checks, and while there
  is no room sleeps `RUNNER_RETRY_INTERVAL_MS` and checks again. A failed count waits too. `heartbeat`
  (the Kafka `payload.heartbeat`) runs every `heartbeatIntervalMs` (default 1s) on its own timer for
  the whole wait, so the consumer stays in its group even though the retry interval is longer than
  the session timeout. `signal` stops it on shutdown.

The station flow (`src/runner/station.flow.ts`) runs: ticket check, [run check](#run-check), clear the
ticket's [older Jobs](#one-worker-per-ticket), budget check (when `RUNNER_BUDGET_CHECK_ENABLED` is on,
and never for a run on a plan), capacity wait, run check and clear again, create the Job, run check
once more, commit. The offset is committed only after
the Job exists (created, or already there for the same run: AlreadyExists), or once the run has ended
and none of its Jobs run. A crash or rebalance before the commit redelivers the message; its create hits
AlreadyExists and commits, so a run never gets a second worker. While the flow waits, the consumer
heartbeats on its own timer, so no heartbeat is passed to the gate.

`max_workers` is a soft limit. Each replica runs two [consumers](#station-consumer), one message at a
time each, and no two consumers coordinate. When they all check at the same time, the count can
briefly go over by one Job with one replica, and by two more for each other replica.

Metrics: `forge_runner_workers_running` (gauge), `forge_runner_waiting{blocked_by}` (how many requests
are waiting: `global` when max_workers Jobs run, `k8s` when the count itself fails, `forge_api` when
the ticket check or the run check gets no answer, `budget` while the budget check says no or gets no answer) and `forge_runner_admission_wait_seconds{outcome}` (histogram;
`admitted` or `aborted`).

Its RBAC (ServiceAccount, Role, RoleBinding, all namespaced) is in `deploy/rbac.yaml`.

### Worker Job template

Every worker Job starts from a Job manifest (a `batch/v1` Job): containers, resources,
nodeSelector, tolerations, volumes and so on go there. In Forge it is the template the
[agent](https://github.com/Grey-Mother/agent) chart publishes, and its
[docs/job-template.md](https://github.com/Grey-Mother/agent/blob/main/docs/job-template.md) is the
contract. The template describes the whole pod and leaves seven text placeholders for the run. The
controller fills them from the `station.requested` message:

| Placeholder      | Filled with                                                                                                 |
| ---------------- | ----------------------------------------------------------------------------------------------------------- |
| `__RUN_ID__`     | The message's `run_id`, in lower case.                                                                      |
| `__AGENT_TYPE__` | The message's `agent_type` (`plan`, `code`, `review`...).                                                   |
| `__TICKET_ID__`  | The message's `ticket_id`: the ticket's id in forge-api, not its key.                                       |
| `__GITHUB_ORG__` | The message's `organization`, in lower case: the GitHub organization the ticket belongs to.                 |
| `__MODEL__`      | The key `default-model` of the template's ConfigMap, a file next to the template. A message names no model. |
| `__RUN_CODE__`   | The message's `run_code`, which only a run on its creator's AI plan has. Empty for a LiteLLM run.           |
| `__MCP_CODE__`   | The message's `mcp_code`, which opens the run's MCP servers in forge. Empty when the message has none.      |

Each value the template uses is checked before it is pasted in, so none can change the structure
of the Job. The check is the contract's pattern, narrowed to what Kubernetes accepts where the
template puts the value: a run id and an agent type end with a letter or digit, an agent type has
at most 57 characters (the ConfigMap name `agent-<type>` then fits in 63), and neither is a word
or number that YAML reads as something other than text (`true`, `null`, `123`), since the template
writes them without quotes. A value that fails the check fails that Job's creation. A value for a
placeholder the template does not have is not checked, so a template without placeholders is used
as it is, and a template without `__MODEL__` needs no `default-model`.

The run code is the exception: a message with a `run_code` and a template without `__RUN_CODE__`
fail the Job's creation, so a run on a plan cannot spend on LiteLLM unnoticed. The message is not
committed, and starts once the template has the placeholder. A LiteLLM run still works with such a
template. The debug route always fills the run code in empty.

A template without `__MCP_CODE__` is not an error, also when the message has an `mcp_code`: the run
starts without forge's MCP servers, and nothing is logged about it. The debug route always fills the
MCP code in empty. Deploy this version of the controller before an agent chart that has the
placeholder: an older controller refuses that template, and then no run starts.

`__GITHUB_ORG__` is how a run reaches its own organization's Secrets and ConfigMaps and no other:
the template writes it after a prefix it fixes, as in `secretName: github-app-__GITHUB_ORG__`, so
no message can name another Secret of the namespace. Its value is a GitHub login in lower case:
letters, digits and dashes, starting and ending with a letter or digit, at most 39 characters. A
login may be `123` or `true`, so a template that writes the placeholder alone must quote it. It is
never empty: a message without `organization` is malformed and dropped, whether or not the template
has the placeholder (see [Station consumer](#station-consumer)). So forge-api must send
`organization` with every request before this version of the controller is deployed.

A placeholder the controller does not know stops it at startup, and fails the Job's creation if
the template is edited to have one later.

The controller then sets the name, namespace, managed-by label and the TTL, and enforces the
safety fields below, whatever the template says. The header of `local/worker-job-template.yaml`
lists them too. A caller can also set the image, command, args and env of a container named
`worker` (the debug routes do); a run that sets none of them leaves the template's containers as
they are.

| Field                                             | Value          | Why                                                                                                                       |
| ------------------------------------------------- | -------------- | ------------------------------------------------------------------------------------------------------------------------- |
| `spec.parallelism`, `spec.completions`            | `1`            | One Job is one worker. The capacity check counts running Jobs, not pods, so a multi-pod Job would run past `max_workers`. |
| `spec.suspend`                                    | `false`        | A suspended Job never starts a pod but still counts as running, so it would hold a capacity slot forever.                 |
| `spec.backoffLimit`                               | `0`            | Kubernetes never retries a failed worker; retries belong to the orchestrator, which decides whether and how to rerun.     |
| `spec.selector`, `spec.manualSelector`            | removed        | Kubernetes generates the selector from the Job's uid. A hand-written one could match, and adopt, another Job's pods.      |
| `spec.ttlSecondsAfterFinished`                    | env TTL        | Kubernetes deletes the finished Job and its pod after `K8S_JOB_TTL_AFTER_FINISHED_SECONDS`, so they do not pile up.       |
| `spec.template.spec.restartPolicy`                | `Never`        | A failed container is not restarted in place; together with `backoffLimit: 0` a failure ends the Job.                     |
| `spec.template.spec.automountServiceAccountToken` | `false`        | Worker code gets no Kubernetes API token, so it cannot act on the cluster.                                                |
| `<prefix>/managed-by` label (Job and pod)         | managed-by env | The running-Job count and the dashboards select on it; a run's or template's labels cannot change it.                     |

In the cluster the template comes from the `agent-job-template` ConfigMap (key `job.yaml`), which
the agent chart installs in the same namespace (chart value `jobs.templateConfigMap`). It is mounted into the
controller pod and read for every Job, so an edit applies to the next run without a restart.
Kubelet refreshes the mounted file about a minute after the ConfigMap changes; mount the whole
ConfigMap as below, not with `subPath`, which never refreshes. The controller also reads it at startup and will not start with a
missing or invalid template; one that breaks later fails that Job's creation with a 500 and is
logged:

```yaml
# In the controller's Deployment
volumes:
  - name: job-template
    configMap:
      name: agent-job-template
containers:
  - name: forge-controller
    volumeMounts:
      - name: job-template
        mountPath: /etc/forge/job-template
        readOnly: true
```

Locally, `K8S_JOB_TEMPLATE_PATH` points at `local/worker-job-template.yaml`, a local-only copy that
is not deployed. Keep it close to the cluster's template so local runs behave the same.

Locally, `K8S_IN_CLUSTER=false` and `KUBECONFIG` point at the kind cluster from `pnpm kind:up` (see
[Local Kubernetes (kind)](#local-kubernetes-kind)), so the debug `POST`/`DELETE` routes never reach
the cluster `kubectl` happens to be on.

## Job creation

Concurrency step 3 (Create) from the design: one worker Job per run, safe to repeat.

- `src/runner/job-name.ts`: `jobName({ runId, ticket, station, attempt })` is
  `<ticket>-<station>-<attempt>-<run id>` in lower case (characters a DNS-1123 label cannot hold
  become `-`), cut to fit, then `-` and 8 hex characters of a sha256 of the raw run, 63 characters
  at most. A long ticket or station cuts the run id short; the hash still covers all of it. The
  same run always gets the same name; the hash keeps runs that sanitize or cut alike (`GM_42` and
  `GM-42`) apart. The run id is a UUID, so its case does not change the name.
- `src/runner/job-creator.ts`: `JobCreator.createForStation(message)` takes a parsed
  `station.requested` message and rejects a run id or a ticket id that is not a UUID
  (`BadRequestError`). It then
  builds the worker Job from the Job template, filling its placeholders with `templateValuesFor`
  (run id, agent type, ticket id, run code, MCP code, and the template's `default-model`, read for
  every Job). It adds
  the `<prefix>/run-id` and `<prefix>/ticket-id` labels (in lower case) on the Job and pod and sets
  `activeDeadlineSeconds` from its config, so a pod that never starts fails instead of holding a worker slot. It sets nothing on a `worker`
  container: the agent's template has none, and its own `prepare` and `agent` containers read the
  run from the placeholders. Station and attempt reach the Job only through its name. A value a
  placeholder does not allow throws `TemplateValueError`, and nothing is created. A Job that already
  exists (409) and carries the same run id resolves `{ name, created: false }`: a redelivered
  message starts no second worker and the caller commits. A 409 for a Job that is gone, being
  deleted or of another run is thrown as `ConflictError`, so the message is retried. Any other error
  is thrown. This holds while the Job exists: once Kubernetes removes a finished Job
  (`K8S_JOB_TTL_AFTER_FINISHED_SECONDS`), a redelivery of the same run would create it again. The
  [run check](#run-check) before the create prevents that for a run forge has ended.

The worker's credentials are Secrets provisioned at deploy time and referenced from the Job template
(the agent's mounts `github-app` and reads `litellm-agent-key`). The controller never reads or writes
Secrets, so its RBAC is unchanged. A missing Secret leaves the pod in `CreateContainerConfigError`,
and the Job counts as running until its `activeDeadlineSeconds` fails it.

## Ticket check

Validation step 2 from the design asks the forge API whether the ticket a
`station.requested` message names exists.

- `src/integrations/forge-api/forge-api.client.ts`: `getTicket(id, requestId, signal?)` calls
  forge-api's `getTicketById`, `GET /v1/tickets/{id}` (a UUID), with `X-Request-Id` and no auth.
  - Returns the ticket for a 2xx whose body is that ticket (same `id`).
  - Returns `undefined` for a 404 whose `{ description }` is forge-api's
    `Ticket '<id>' does not exist`.
  - Throws `InvalidTicketIdError` for an id that is not a UUID, without calling forge-api.
  - Throws `ForgeApiError` (logged) for everything else: timeout, connection error, 5xx, any other
    4xx, any other 404 (forge-api's unknown-route 404, an ingress's page) and any other 2xx.
- `src/runner/ticket-check.ts`: `TicketCheck.waitForTicket({ ticketId, requestId }, { signal, heartbeat, heartbeatIntervalMs })`
  resolves the ticket (go on to the next check) or `undefined`, which means drop the message: the
  Kafka loop commits it and creates no Job. A missing ticket is logged and counted; an invalid id is
  logged as a bad message and not counted. On any other error it sleeps `RUNNER_RETRY_INTERVAL_MS`
  and asks again, with nothing committed. An abort (shutdown, rebalance) rejects with its reason.
  `heartbeat` runs on its own timer for the whole check, as in `waitForCapacity`.

Metrics: `forge_runner_tickets_not_found_total` (counter) and `forge_runner_waiting{blocked_by="forge_api"}`
(how many requests are waiting for forge-api to answer).

## Budget check

Validation step 3 from the design asks forge-api whether the month's budget allows more runs. It is
off unless `RUNNER_BUDGET_CHECK_ENABLED` is `true` (chart: `runner.budgetCheckEnabled`, default
`false`). Keep it off until forge-api serves `GET /v1/budget` (GM-035).

- `src/integrations/forge-api/forge-api.client.ts`: `getBudget(requestId, signal?)` calls forge-api's
  `getBudget`, `GET /v1/budget`, with `X-Request-Id` only (no `X-User-Id`, no auth).
  - Returns `{ allowed }` for a 2xx whose body has a boolean `allowed`.
  - Throws `ForgeApiError` (logged) for everything else: timeout, connection error, 4xx, 5xx and
    any other 2xx.
- `src/runner/budget-check.ts`: `BudgetCheck.isAllowed({ ticketId, requestId }, signal)` resolves
  `true` when forge-api allows, and `false`, logged, when it does not or gives no usable answer. An
  abort rejects with its reason. It never sleeps.
- The station flow runs it after the ticket check. On `false` it sleeps `RUNNER_RETRY_INTERVAL_MS`
  and starts again from the ticket check, so a ticket deleted meanwhile is dropped. Nothing is
  created or committed while it waits; the consumer heartbeats for the whole flow. On `true` it goes
  on to the capacity wait. With the flag off, the flow skips the check.
- A run on its creator's AI plan (a message with a `run_code`) is never asked about: the budget
  counts LiteLLM cost only. The ticket check and the capacity wait still apply.

Metrics: `forge_runner_waiting{blocked_by="budget"}` (how many requests are sleeping on the budget;
the ticket re-check is not counted under it).

## Run check

forge can end a run (a stop, a timeout) while its request still waits here. The station flow
therefore asks forge-api for the run three times: before the budget and capacity waits (and again
after each budget wait), after the capacity wait, and after the Job is created.

- `src/runner/run-check.ts`: `RunCheck.isOpen({ ticketId, runId, requestId }, signal)` resolves `true`
  for a run that is `requested` or `running`. Any other status, a missing run and a missing ticket
  resolve `false`, logged with the status. When forge-api gives no usable answer it sleeps
  `RUNNER_RETRY_INTERVAL_MS` and asks again, so an outage drops no request. An abort rejects.
- `src/integrations/forge-api/forge-api.client.ts`: `getRun(ticketId, runId, requestId, signal?)`
  reads the run from the `runs` of `GET /v1/tickets/{id}`. It does not use the run's own route,
  `GET /v1/tickets/{id}/runs/{run_id}`: forge-api wants a user session there and answers the
  controller `401`, which would be retried forever. A ticket without valid `runs` is a
  `ForgeApiError`, never a missing run. **Deploy a forge-api whose tickets carry `runs` first**: against
  an older one every request waits here, logged as `forge-api ticket lists no runs`.
- When a check finds the run ended, or the ticket check finds no ticket, the flow deletes the run's
  running Jobs and commits. Before the create there is normally none; one is left when the controller
  stopped between the create and the last check, or when that check's delete failed. The first check
  comes before the waits because such a Job may hold the very slot the request would wait for. If the
  delete fails, nothing is committed and the message is retried.

The last check closes the gap a stop could slip through: a [stop](#command-consumer) handled just
before the create finds no Job to delete. It relies on forge storing the ended run before it publishes
the stop.

Metrics: `forge_runner_waiting{blocked_by="forge_api"}`, shared with the ticket check. While forge-api
is down at the last check, the Job runs but its request stays uncommitted, and later requests in
that partition wait.

## One worker per ticket

Two workers of one ticket would push to the same branch. A new run's Job is therefore created only
once every older worker of its ticket is gone. forge ends a ticket's run before it requests the next
one, so when a request's run is open, a Job of the same ticket with another run id is stale: its stop
was lost, or its pod is still shutting down.

- `src/runner/older-jobs.ts`: `OlderJobs.clear({ ticketId, runId, requestId }, signal)` lists the Jobs
  with the controller's `<prefix>/managed-by` label and the ticket's `<prefix>/ticket-id` label. It
  deletes those of another run that still run, then lists again every 2 seconds until they are gone.
  A Job that is already terminating, from a stop for example, is only waited for. A finished Job is
  left alone. Deletes are in the foreground, so a Job is gone only after its pod is.
- The station flow calls it twice, each time right after a [run check](#run-check) that finds the run
  open: before the budget and capacity waits, since a stale Job may hold the very slot the request
  would wait for, and again just before the create.
- One wait lasts at most `RUNNER_OLDER_JOB_WAIT_MS` (chart: `runner.olderJobWaitMs`, default `150000`).
  Keep it a little above the worker pod's termination grace period: the default allows for 120 seconds,
  plus 30 for Kubernetes to remove the pod and the Job.
- Past the limit, on a Kubernetes error, or on a shutdown or rebalance, no Job is created and nothing
  is committed. The message is retried, and the retry waits for what is left.

The cost: a consumer handles one message at a time, so while one request waits, the other requests of
its consumer group wait too, for up to the limit per try. A pod that never goes away, on a dead node
for example, holds up its group until the pod is removed or forge ends the run.

A Job created before this version has no `<prefix>/ticket-id` label and is never matched, so the rule
covers a ticket from its first run after the upgrade.

Metrics: `forge_runner_older_jobs_deleted_total` (counter) and
`forge_runner_older_job_wait_seconds{outcome}` (histogram; `gone`, `timeout`, `aborted` or `failed`),
observed only when there was a Job to wait for. Each delete is logged with the ticket id, the old run
id and the new run id.

## Station consumer

`src/runner/station.consumer.ts` is step 1 (Take) of the Runner Controller flows. It is off unless
`RUNNER_STATION_CONSUMER_ENABLED` is `true` (chart: `runner.stationConsumerEnabled`, default
`false`). When on, at boot two consumers subscribe to `KAFKA_STATION_REQUESTED_TOPIC` (`forge.station.requested`) with autoCommit off, and
each handles one message at a time. An offset is committed only when the flow says the message is done.
A group with a committed offset resumes from it. In a new consumer group (first deploy, a new group
id, a CI branch's own group), both consumers start at the end of the topic, so they do not replay old
requests; requests sent before the first join are not processed. forge fails a run whose request was
missed after its `RUN_REQUESTED_TIMEOUT`, and requests it again.

Each consumer has its own group, so a LiteLLM run that waits for budget does not hold up a run on a
plan. Both groups read every message, and each commits the other's without acting on it:

| Group                                          | Starts                                      | Malformed messages |
| ---------------------------------------------- | ------------------------------------------- | ------------------ |
| `<KAFKA_BASE_GROUP_ID>.station-requested`      | LiteLLM runs: messages without a `run_code` | Counted and logged |
| `<KAFKA_BASE_GROUP_ID>.station-requested-plan` | Runs on a plan: messages with a `run_code`  | Committed silently |

Consumer lag alerts must cover both groups, and that of the [command consumer](#command-consumer). Deploy this version before forge-api's
`AI_CREDENTIALS_KEY` is set: an older version would start runs on a plan without their code.

- The message is parsed with `src/runner/station.message.ts`: a JSON object with `run_id` and
  `ticket_id` (UUIDs), `ticket_key` and `station` (1 to 63 letters, digits, `.`, `_` or `-`,
  starting with a letter or digit), `agent_type` (what the template's `__AGENT_TYPE__` takes, see
  [Worker Job template](#worker-job-template); forge-api sends `plan`, `code` or `review`),
  `attempt` (an integer from 0 to 1000), `repositories` (an array of `owner/repo`, empty until the ticket is planned)
  and `organization` (the login of the ticket's GitHub organization, in either case: what the
  template's `__GITHUB_ORG__` takes once lowered). All are required. `run_code` (64 lower-case hex
  characters) is optional: only a run on its creator's AI plan has one. It is a secret, and is never
  logged. `mcp_code` (64 lower-case hex characters) is optional too: it opens the run's MCP servers
  in forge. It is also a secret that is never logged, and it changes neither the consumer group nor
  the budget check. Other fields are ignored. The ticket
  check looks the ticket up by `ticket_id`; `ticket_key` is logged. Example:

  ```json
  {
    "run_id": "3f1c2a9e-7b4d-4e0a-9c61-2d8f5b7a1e44",
    "ticket_id": "9b2e6c1d-0a3f-4c8b-8e7d-5f4a2b1c9d07",
    "ticket_key": "GM-42",
    "station": "build",
    "agent_type": "code",
    "attempt": 1,
    "repositories": ["grey-mother/forge", "grey-mother/agent"],
    "organization": "grey-mother"
  }
  ```

- Malformed (no value, over 64 KiB, not JSON, or not that shape): logged, counted in
  `forge_runner_messages_malformed_total{reason}` (`empty`, `too_large`, `json`, `schema`) by the
  `station-requested` group only, and committed by both. It can never succeed. The schema is not confirmed with the producer yet: confirm it
  before turning the consumer on, and alert on any increase of
  `forge_runner_messages_malformed_total{reason="schema"}`, since a mismatch drops every message.
- Valid, and this group's: handed to the flow once a heartbeat confirms this replica still holds the partition. While
  the flow waits, the consumer calls kafkajs's heartbeat every third of
  `KAFKA_IDLE_HEARTBEAT_INTERVAL` (kafkajs sends one about once an interval), so the group does not
  hand the partition to another replica. The offset is committed after the flow resolves, if the
  partition is still assigned to this replica.
- The partition is lost: a heartbeat reports a rebalance, a rejoin gave the partition to another
  replica, or no heartbeat has been answered for `KAFKA_SESSION_TIMEOUT` minus two ticks. The flow
  stops, nothing is committed, and kafkajs rejoins the group; the message is redelivered to whoever
  holds the partition. `KAFKA_SESSION_TIMEOUT` must be at least `KAFKA_IDLE_HEARTBEAT_INTERVAL`
  plus the 5 s fetch wait plus four ticks (30000 for the default 10000 interval), or the controller
  does not start.
- The flow fails: nothing is committed, `forge_runner_flow_failures_total` goes up, and kafkajs
  retries the message, then restarts the consumer.
- A consumer crash kafkajs will not restart from starts the graceful shutdown (clients and HTTP
  server closed) and exits 1, so Kubernetes restarts the pod. During a shutdown already running,
  that shutdown owns the exit.
- Shutdown stops the in-flight flow first, then disconnects.

The flow wired at boot (`src/runner/station.flow.ts`) is described in [Concurrency](#concurrency). A
missing or invalid ticket is committed with no Job, and any running Job of its run is deleted. A
found ticket whose run is open waits for the ticket's [older Jobs](#one-worker-per-ticket) to be
gone, then for budget (when the budget check is on and the run is not on a plan), then for capacity.
The [run check](#run-check) runs before these waits, and again before and after its Job is created,
and the message is committed. A failed create is not committed and is retried.

## Command consumer

`src/runner/command.consumer.ts` reads commands for running workers from `KAFKA_STATION_COMMANDS_TOPIC`
(`forge.station.commands`), in its own group `<KAFKA_BASE_GROUP_ID>.station-commands`. A stop is
therefore handled while the station consumers wait for a worker slot, or are turned off. It is on
unless `RUNNER_COMMAND_CONSUMER_ENABLED` is `false` (chart: `runner.commandConsumerEnabled`, default
`true`).

**The topic must exist before the deploy**, unless the Kafka cluster creates topics by itself: the
controller does not start without it. The group reads the topic from its
beginning, and so does a partition with no committed offset on every later join: no stop is skipped,
and one handled again finds no running Job.

The one command is `stop`, which deletes the running worker Job of a run:

```json
{
  "type": "stop",
  "run_id": "3f1c2a9e-7b4d-4e0a-9c61-2d8f5b7a1e44",
  "ticket_id": "9b2e6c1d-0a3f-4c8b-8e7d-5f4a2b1c9d07",
  "ticket_key": "GM-42",
  "station": "build",
  "attempt": 1,
  "reason": "stopped"
}
```

`type` and `run_id` (a UUID) are required. The other fields are only logged: one that is missing or
not valid is left out and never blocks a stop. Fields not listed here are ignored.

| Message                                                                        | Result         | Offset        |
| ------------------------------------------------------------------------------ | -------------- | ------------- |
| Stop, and the run has a running Job                                            | `deleted`      | Committed     |
| Stop, and the run has no Job, or only finished or terminating ones             | `not_found`    | Committed     |
| Another `type`, whatever its other fields are                                  | `unknown_type` | Committed     |
| No value, over 64 KiB, not JSON, no `type`, or a stop without a valid `run_id` | `malformed`    | Committed     |
| Stop, but Kubernetes fails or does not answer the list or the delete           | not counted    | Not committed |

The offset of a stop is committed once Kubernetes accepts the delete. The Job then stays,
terminating, until its pod is gone, and the ticket's next run [waits for it](#one-worker-per-ticket). An uncommitted stop is delivered again, and later commands in that
partition wait for it. Handling one twice is safe: the second time finds no running Job.

Metrics: `forge_runner_commands_total{type,result}` (counter; `type` is `stop` or `unknown`).

## Polling forge

With `RUN_QUEUE=poll` the controller asks forge for runs and needs no Kafka: neither the station nor
the command consumer is built. `RUNNER_STATION_CONSUMER_ENABLED=true` turns the poller on. It works
with both backends.

Every `RUN_POLL_INTERVAL_MS`, `src/runner/run-poller.ts`:

1. Lists the runs its backend knows, and sends their ids to forge in
   `GET /v1/controller/runs?running=<ids>`, with `CONTROLLER_TOKEN` as a bearer token.
2. Removes the workers of the runs forge answers as `ended`. A stopped run arrives this way too.
3. Reports a run as failed when its containers have finished and forge still has it open
   (`PATCH /v1/tickets/{id}/runs/{run_id}`). An agent reports before it exits, so such a run died.
   The reason holds only the container, its exit code, "out of memory" or the deadline. With
   Kubernetes nothing is reported: forge's own timeout ends those runs.
4. Starts the `requested` runs it does not know yet, through the same checks as a Kafka message:
   ticket, run, budget and capacity. As with Kafka, runs on an AI plan and the others wait in two
   separate lanes, one run at a time each.

A malformed entry is logged, counted and skipped. A failed start is counted in
`forge_runner_flow_failures_total` and tried again in a later poll, after the runs that did not
fail. When forge does not answer, the next poll tries again.

## Docker backend

With `RUNNER_BACKEND=docker`, which needs `RUN_QUEUE=poll`, a run is two containers of the agent
image: `prepare`, then `agent`. The controller uses no Kubernetes client and no Job template, and
does not mount `/v1/k8s/*`. It needs Docker 25 or newer.

**Access to the Docker socket is root access to the machine.** Whoever controls the controller
controls the host. Agents never get the socket.

- `src/integrations/docker/docker.client.ts`: the Docker Engine API over its Unix socket.
- `src/runner/docker-spec.ts`: the containers of a run. They mirror the agent chart's Job template:
  user 1000, no capabilities, no new privileges, a memory limit without swap.
- `src/runner/docker-files.ts`: the operator's files for a run.
- `src/runner/docker-phase.ts`: where a run is, from its containers alone.
- `src/runner/docker-workers.ts`: starts, watches and removes runs.

Containers are named `<prefix>-<run id>-prepare` and `-agent`, and the run's four volumes start with
the same `<prefix>-<run id>`. A run that already has containers is never started again. Docker is the
only record, so a restarted controller goes on with the runs it finds, and agents keep running while
it is away.

One worker per ticket holds here too: before a run starts, the ticket's other runs (the same
`forge.ticket-id`) are stopped and removed, finished ones included. If that fails, the new run does
not start, and a later poll tries again. A shutdown ends an image pull that is still going, and
starts nothing after it.

Every 2 seconds the controller starts the agent of a run whose `prepare` succeeded, stops a run older
than `RUNNER_JOB_ACTIVE_DEADLINE_SECONDS`, and removes what a crash left half made. Do not prune the containers with
the label `forge.owner`: a finished run is then forgotten without a report. A finished run
frees its slot at once, but its containers and volumes stay until forge lists it as ended.

Limits:

- Docker cannot limit the size of a run's volumes.
- The short-lived GitHub token is on a normal volume, not in memory. It is removed with the run.
- Images are pulled without a registry login: pull a private agent image by hand first.
- A run that cannot start at all (a wrong image, an organization that is not listed) is not
  reported. The controller logs why and keeps trying until forge gives up on the run.

### What the homelab bundle must provide

**Settings.** The variables with a default below may be left out.

| Variable               | Default      | Description                                                                      |
| ---------------------- | ------------ | -------------------------------------------------------------------------------- |
| `RUN_QUEUE`            | `kafka`      | `kafka` or `poll`. The bundle sets `poll`.                                       |
| `RUNNER_BACKEND`       | `kubernetes` | `kubernetes` or `docker`. The bundle sets `docker`.                              |
| `RUN_POLL_INTERVAL_MS` | `5000`       | Milliseconds between two polls, at least 1.                                      |
| `CONTROLLER_TOKEN`     | **required** | Secret. The same value as forge's `CONTROLLER_TOKEN`. Required only with `poll`. |

With `RUNNER_BACKEND=docker`:

| Variable                      | Default                                      | Description                                                                                             |
| ----------------------------- | -------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| `AGENT_IMAGE`                 | **required**                                 | The agent image, with its tag or digest.                                                                |
| `DOCKER_NETWORK`              | **required**                                 | An existing network the agents join.                                                                    |
| `DOCKER_FILES_DIR`            | **required**                                 | Absolute path **on the host** of the folder below.                                                      |
| `DOCKER_GITHUB_ORGANIZATIONS` | empty                                        | GitHub logins, separated by commas. Empty means one organization; any login means the "several" layout. |
| `DOCKER_PREFIX`               | `forge`                                      | Name prefix and owner label. Two installs on one machine need different ones.                           |
| `DOCKER_SOCKET_PATH`          | `/var/run/docker.sock`                       | The Docker socket, as the controller sees it.                                                           |
| `AGENT_PREPARE_MEMORY_MB`     | `1024`                                       | Memory limit of `prepare`.                                                                              |
| `AGENT_MEMORY_MB`             | `6144`                                       | Memory limit of `agent`.                                                                                |
| `AGENT_TIMEOUT`               | `2700`                                       | Seconds an agent works before it stops itself. Must be below `RUNNER_JOB_ACTIVE_DEADLINE_SECONDS`.      |
| `GITHUB_HOST`                 | `github.com`                                 | The GitHub host.                                                                                        |
| `GITHUB_API_URL`              | empty                                        | GitHub's API, when it is not the host's usual one.                                                      |
| `GIT_AUTHOR_NAME`             | `grey-mother-agent`                          | Author of the agents' commits.                                                                          |
| `GIT_AUTHOR_EMAIL`            | `grey-mother-agent@users.noreply.github.com` | Their email address.                                                                                    |
| `LLM_API`                     | `auto`                                       | `auto`, `openai` or `anthropic`.                                                                        |
| `LLM_BASE_URL`                | empty                                        | The LLM gateway. An install that uses only AI plans leaves the `LLM_` variables empty.                  |
| `LLM_API_KEY`                 | empty                                        | Secret. The gateway's key.                                                                              |
| `LLM_MODEL`                   | empty                                        | The model.                                                                                              |
| `LLM_MODEL_OPTIONS`           | empty                                        | The model's options.                                                                                    |

These [existing variables](#environment-variables) have no default and must be set too: `CLUSTER`,
`APP_NAME`, `LOG_LEVEL`, `PORT`, `HTTP_TIMEOUT`, `SERVER_KEEP_ALIVE_TIMEOUT`,
`SERVER_SHUTDOWN_TIMEOUT`, `SERVER_SHUTDOWN_DELAY`, `EXIT_ON_PROCESS_ERROR`,
`ENABLE_DEBUG_ROUTES` (`false`), `RUNNER_MAX_WORKERS`, `RUNNER_RETRY_INTERVAL_MS`,
`RUNNER_JOB_ACTIVE_DEADLINE_SECONDS`, `RUNNER_OLDER_JOB_WAIT_MS` (`150000`; Docker removes older
runs at once, so nothing waits for it there), `RUNNER_STATION_CONSUMER_ENABLED` (`true`, or nothing is
polled), `RUNNER_COMMAND_CONSUMER_ENABLED` (not used with `poll`), `RUNNER_BUDGET_CHECK_ENABLED`,
`FORGE_API_URL` and `FORGE_API_TIMEOUT_MS`. The `KAFKA_*` and `K8S_*` variables are not needed.

**Files.** `DOCKER_FILES_DIR` holds these; `<org>` is the login in lower case. They are read for every
run, so an edit applies to the next one.

| What                                                             | One organization | Several               | Goes to                          |
| ---------------------------------------------------------------- | ---------------- | --------------------- | -------------------------------- |
| GitHub App: `app-id`, `private-key.pem` and `org`. **Required.** | `github-app/`    | `github-app-<org>/`   | `prepare`, `/secrets/github-app` |
| The organization's docs. Optional.                               | `org-context/`   | `org-context-<org>/`  | `prepare`, `/context`            |
| Overrides of one agent type. Optional.                           | `agent-<type>/`  | `agent-<type>.<org>/` | `agent`, `/config`               |
| Extra env for every run, `KEY=VALUE` lines. Optional.            | `agent-env`      | `agent-env`           | `agent`'s env                    |
| Extra env for one organization, `KEY=VALUE` lines. Optional.     | not used         | `agent-env-<org>`     | `agent`'s env                    |

`agent-env` can replace a variable the controller sets for the agent, such as `LLM_MODEL`.
`agent-env-<org>` cannot, not even one the controller sets to an empty value.

**The controller's container:**

- Mount `DOCKER_FILES_DIR` read-only at the **same path** as on the host: the controller reads the
  files there, and gives Docker the same path for the agents.
- Mount the Docker socket.
- Run as user 1000, which is the image's default, and not as root. The controller refuses to start
  as another user.
- Add the group of the socket with `group_add`. This prints its id: `stat -c '%g' /var/run/docker.sock`
- The files must be readable to user 1000 itself, not only through the socket's group: agents run as
  user 1000 without that group. A file that only the group can read passes the check at startup, and
  then `prepare` fails.

**Around it:**

- `DOCKER_NETWORK` is a network of its own for the agents. It holds only what agents need: forge, and
  the LLM gateway if one is used. Never put the database in it, and never use Docker's `host` network:
  agents of every organization run repository code there, and can reach everything in it.
- The network exists before the controller starts, and `FORGE_API_URL` works both from the controller
  and from a container in that network: agents get the same URL.
- forge's `RUN_REQUESTED_TIMEOUT` is raised to a day. Runs wait in forge for a free slot, and the
  default of 15 minutes would fail them.
- `CONTROLLER_TOKEN` is the same in forge and in the controller.

## Environment variables

Validated in `src/helpers/env.ts` using [envalid](https://github.com/af/envalid). The typed `env`
object is inferred directly from the validators, so there is no separate interface to keep in sync.

**All variables are required.** There are no schema defaults — a missing or invalid value makes the
process print a report and exit at import time. Values are supplied by `.env`, which `loadEnv.sh`
generates per environment (see below); the "Local" column shows what `./loadEnv.sh local` writes.

The exceptions: with `RUN_QUEUE=poll` the `KAFKA_*` variables may be missing, and with
`RUNNER_BACKEND=docker` the `K8S_*` ones. The variables of those two modes are in `env.modes.ts` and
`env.docker.ts`, and are listed under [What the homelab bundle must provide](#what-the-homelab-bundle-must-provide).

| Variable                             | Type   | Local                              | Description                                                                               |
| ------------------------------------ | ------ | ---------------------------------- | ----------------------------------------------------------------------------------------- |
| `CLUSTER`                            | string | `local`                            | Deployment environment. One of: `local`, `staging`, `production`.                         |
| `APP_NAME`                           | string | `forge-controller`                 | Logical service name, used in logs/metrics.                                               |
| `LOG_LEVEL`                          | string | `debug`                            | Pino log verbosity: `trace`, `debug`, `info`, `warn`, `error`, `fatal`.                   |
| `PORT`                               | int    | `4500`                             | HTTP server port (`3000` in staging/production).                                          |
| `HTTP_TIMEOUT`                       | number | `30000`                            | Default HTTP timeout for outbound requests (ms).                                          |
| `SERVER_KEEP_ALIVE_TIMEOUT`          | int    | `60000`                            | Node server keep-alive timeout (ms).                                                      |
| `SERVER_SHUTDOWN_TIMEOUT`            | int    | `1`                                | Max time to wait for graceful shutdown (ms).                                              |
| `SERVER_SHUTDOWN_DELAY`              | int    | `1`                                | Delay before starting graceful shutdown (ms).                                             |
| `EXIT_ON_PROCESS_ERROR`              | bool   | `false`                            | Exit on `unhandledRejection` / `uncaughtException`. `false` logs only.                    |
| `KAFKA_HOST`                         | string | `<host-ip>:9092`                   | Kafka broker. Provided by ArgoCD outside local.                                           |
| `KAFKA_ACKS`                         | number | `1`                                | Required acks: `-1` all in-sync replicas, `0` none, `1` leader only.                      |
| `KAFKA_BASE_GROUP_ID`                | string | `forge-controller-local`           | Consumer group prefix; CI appends the branch slug.                                        |
| `KAFKA_SESSION_TIMEOUT`              | number | `30000`                            | Kafka consumer session timeout (ms).                                                      |
| `KAFKA_IDLE_HEARTBEAT_INTERVAL`      | number | `10000`                            | Kafka consumer heartbeat interval (ms).                                                   |
| `KAFKA_STATION_REQUESTED_TOPIC`      | string | `forge.station.requested`          | Topic the runner consumes; one message asks for one worker Job.                           |
| `KAFKA_STATION_COMMANDS_TOPIC`       | string | `forge.station.commands`           | Topic of the commands for running workers; must exist.                                    |
| `K8S_NAMESPACE`                      | string | `grey-mother`                      | Namespace the worker Jobs run in.                                                         |
| `K8S_IN_CLUSTER`                     | bool   | `false`                            | `true` uses the pod's service account, `false` the local kubeconfig.                      |
| `KUBECONFIG`                         | string | `./local/kind.kubeconfig`          | Local only: the kind cluster from `pnpm kind:up`. Unset in the cluster.                   |
| `K8S_LABEL_PREFIX`                   | string | `forge`                            | Prefix of the worker Job label keys (`<prefix>/managed-by`, `<prefix>/run-id`, ...).      |
| `K8S_MANAGED_BY_LABEL`               | string | `runner-controller`                | Value of the `<prefix>/managed-by` label on worker Jobs.                                  |
| `K8S_JOB_TTL_AFTER_FINISHED_SECONDS` | int    | `3600`                             | `ttlSecondsAfterFinished` on worker Jobs.                                                 |
| `K8S_JOB_TEMPLATE_PATH`              | string | `./local/worker-job-template.yaml` | Worker Job template; `/etc/forge/job-template/job.yaml` (ConfigMap mount) in the cluster. |
| `K8S_REQUEST_TIMEOUT_MS`             | int    | `10000`                            | Kubernetes API timeout (ms) for creating, reading, listing and deleting worker Jobs.      |
| `ENABLE_DEBUG_ROUTES`                | bool   | `true`                             | Mount `/v1/k8s/*`. `false` in production.                                                 |
| `RUNNER_MAX_WORKERS`                 | int    | `10`                               | `runner.concurrency.max_workers`: Jobs are created only while fewer run.                  |
| `RUNNER_STATION_CONSUMER_ENABLED`    | bool   | `false`                            | Consume `station.requested`; see [Station consumer](#station-consumer).                   |
| `RUNNER_COMMAND_CONSUMER_ENABLED`    | bool   | `true`                             | Consume station commands; see [Command consumer](#command-consumer).                      |
| `RUNNER_BUDGET_CHECK_ENABLED`        | bool   | `false`                            | Ask forge-api's budget after the ticket check; see [Budget check](#budget-check).         |
| `RUNNER_RETRY_INTERVAL_MS`           | int    | `15000`                            | `runner.concurrency.retry_interval`: the sleep while full, out of budget or no answer.    |
| `RUNNER_JOB_ACTIVE_DEADLINE_SECONDS` | int    | `3600`                             | `activeDeadlineSeconds` on worker Jobs (at least 1); a pod that never starts fails then.  |
| `RUNNER_OLDER_JOB_WAIT_MS`           | int    | `150000`                           | Longest wait for older Jobs; see [One worker per ticket](#one-worker-per-ticket).         |
| `FORGE_API_URL`                      | url    | `http://<host-ip>:4600`            | The forge API's base URL; in the cluster, the chart's required `forgeApi.url`.            |
| `FORGE_API_TIMEOUT_MS`               | int    | `5000`                             | forge-api request timeout (ms, at least 1); a timeout counts as no answer.                |

Notes:

- `int` fields reject non-integers (e.g. `PORT=4500.5` fails); `number` fields accept any numeric value.
- Unknown environment variables are ignored rather than rejected, so `loadEnv.sh` can write extras
  such as `HOST_IP`, `APP_URL`, and `KAFKAJS_NO_PARTITIONER_WARNING` without touching the schema.

## Working with loadEnv.sh

The repository includes `loadEnv.sh` to make environment setup explicit and reproducible.

What it does:

- Defaults to `local` when no argument is provided
- Deletes the old `.env` and writes a fresh file with a generated header
- Sets common variables and environment-specific overrides
- Provides `setv KEY=VALUE` to export, echo, and upsert a variable into `.env`

Supported environments: `local`, `staging`, `production`.

Examples:

```bash
# Generate .env for local (default)
./loadEnv.sh

# or explicitly
./loadEnv.sh local

# Staging
./loadEnv.sh staging

# Production
./loadEnv.sh production
```

Important:

- `setv` accepts only `KEY=VALUE` form.
- Running `./loadEnv.sh ...` in a subshell will create `.env` but not export variables to your current interactive shell. Use `source ./loadEnv.sh <env>` when you also want exports in the current shell.

## Getting started

Prerequisites:

- Node.js 26+ (see `.nvmrc`)
- pnpm (this repo uses pnpm as its package manager). With Node 26 the simplest way is Corepack, which no longer ships with Node: `npm install -g corepack && corepack enable` — it picks up the pinned version from `package.json` (`packageManager`). Alternatively install it globally: `npm install -g pnpm`.

Install:

```bash
pnpm install --frozen-lockfile
```

Generate environment and run (debug/dev):

```bash
# Create .env for local and export vars into this shell
source ./loadEnv.sh local

# Start in dev (ts-node-dev with auto-restart)
pnpm start:debug
```

## Developer experience

### Local dependencies (devstack)

This repo includes a small devstack that spins up common dependencies via Docker Compose. Current services:

- Kafka (broker) on `localhost:9092`
- Kafka UI on `http://localhost:8080`

Prerequisites:

- Docker Desktop or Docker Engine + docker compose plugin

Usage:

```bash
# Start all services
pnpm devstack
```

Notes:

- The compose file lives at `scripts/dependencies/docker-compose.yaml`.
- If your app don't need some of the services, remove them from `scripts/dependencies/docker-compose.yaml`

### Local Kubernetes (kind)

`scripts/kind.sh` creates a [kind](https://kind.sigs.k8s.io) cluster named `forge` with the
`K8S_NAMESPACE` namespace and `deploy/rbac.yaml` applied. It runs the same way locally and in CI,
and creating the cluster again is a no-op.

Prerequisites (macOS): `brew install colima docker docker-compose kind kubectl`, then `colima start`.

```bash
pnpm kind:up     # create the cluster, namespace and RBAC
pnpm kind:down   # delete it
```

The cluster's kubeconfig goes to `local/kind.kubeconfig` (git-ignored), not `~/.kube/config`, so it
never changes your `kubectl` context. `./loadEnv.sh local` sets `KUBECONFIG` to that file. To use
`kubectl` against it: `export KUBECONFIG=$PWD/local/kind.kubeconfig`.

### Running locally

```bash
./loadEnv.sh local   # .env for local
pnpm devstack        # Kafka
pnpm kind:up         # Kubernetes
pnpm start:debug     # the service on :4500
curl localhost:4500/v1/k8s/capacity
```

### Testing:

```bash
# Unit tests
pnpm unit-tests

# Integration test of the Docker backend: needs Docker on Linux, nothing else
pnpm integration-tests tests/integration/docker-workers.test.ts

# System/ integration tests
./loadEnv local
pnpm start
pnpm system-tests
```

### Linting & formatting:

```bash
pnpm lint
pnpm lint:fix
pnpm prettier:check
pnpm prettier:write
```

`pnpm install` also installs git hooks ([lefthook](https://lefthook.dev), see `lefthook.yml`): pre-commit runs eslint/prettier with auto-fix on staged files, pre-push runs `pnpm type-check`. Skip once with `--no-verify`, or for a shell session with `LEFTHOOK=0`.

## OpenAPI validation

Requests to user routes are validated by `openapi-validator-middleware` using `src/docs/swagger.yaml`. Update the schema to evolve your API; the validator will enforce it at runtime.

## Graceful shutdown

The server installs SIGINT/SIGTERM handlers and will:

- Delay shutdown by `SERVER_SHUTDOWN_DELAY` ms
- Stop receiving connections
- Ask clients to close connections
- Force-exit after `SERVER_SHUTDOWN_TIMEOUT` ms if needed

## Process-level errors

`src/app.ts` installs handlers for the two events Node raises when an error escapes the app —
`unhandledRejection` and `uncaughtException`. Both log at `fatal`; `EXIT_ON_PROCESS_ERROR` decides
what happens next.

- `false` (default) — log and keep running. A lone rejected promise, such as a kafkajs heartbeat
  rejecting mid-rebalance, leaves the rest of the process intact, and taking the whole service down
  for one is worse than logging it.
- `true` — log, then exit with code `1` so the orchestrator restarts on clean state. Worth
  considering because of `uncaughtException`: a throw can unwind out of the middle of a library's
  synchronous state transition, leaving a long-lived client in a state its author never planned for.

Either way, alert on the `fatal` log line.

## CI/CD

There is no CI yet. The template's GitHub workflows call `EdgeGamingGG/ReusableWorkflows`, which this
org cannot reach, so they were removed. Until CI is set up here, run `pnpm type-check`, `pnpm lint` and
`pnpm test` locally (lefthook runs the type-check on pre-push).

## Metrics

The latency panels can't read above the largest histogram bucket, which is 0.5s by default. If routes
regularly take longer, pass `durationBuckets` to the metrics middleware in `src/app.ts`.

## Project structure

```
src/
  app.ts                 # Build Koa app, register middlewares & routes
  index.ts               # Bootstrap server & graceful shutdown
  helpers/
    env.ts               # Typed env loader/validator
    logger.ts            # Pino logger
    graceful-shutdown.ts # Graceful shutdown handler
  integrations/kafka/    # Generic Kafka consumer (station.requested, started at boot)
  integrations/k8s/      # Kubernetes client, Jobs and Pods repositories
  integrations/docker/   # Docker Engine API client
  runner/                # Station flow and its checks, Kafka consumers, poller, Docker backend
  middlewares/           # Error handler, logging, context (assign ctx.context), swagger validator
  servers/
    health/              # /health
    k8s/                 # /v1/k8s debug routes
  docs/swagger.yaml      # OpenAPI spec
deploy/rbac.yaml         # Namespaced RBAC for the controller
local/worker-job-template.yaml # Worker Job template for local runs only
loadEnv.sh               # .env generator (with setv)
```
