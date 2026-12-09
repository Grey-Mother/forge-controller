<p align="center">
  <img src="https://raw.githubusercontent.com/koajs/koa/HEAD/docs/logo.png" alt="Koa Logo" width="480"/>
</p>

# forge-controller

The Factory runner controller. It reads `station.requested` from Kafka, checks the ticket, the
budget and the running worker Jobs, then creates a worker Job in Kubernetes. See the design doc
"Factory — Runner Controller" for the full flow.

Built on [koa-backend-template](https://github.com/EdgeGamingGG/koa-backend-template): typed env via
envalid, Pino logging, OpenAPI request validation, Prometheus metrics and graceful shutdown.

## Endpoints

- `GET /health`: Simple health endpoint
- `GET /metrics`: Prometheus metrics (provided by `prometheus-api-metrics`)

## Deploying with Helm

The chart in `chart/forge-controller` installs the controller on Kubernetes: a Deployment, a
Service for `/health` and `/metrics`, and a ServiceAccount with the Role that lets it manage Jobs
in the release's namespace. The Jobs it creates run in that namespace too.

The chart installs neither of its two prerequisites:

- **Kafka.** Give the chart the broker addresses; it refuses to install without them. The
  controller connects to Kafka without TLS and without authentication.
- **The Job template.** A ConfigMap in the release's namespace whose key `job.yaml` holds the
  `batch/v1` Job every Job starts from. The default name is `agent-job-template`, the ConfigMap
  the Grey-Mother agent chart publishes. Until it exists, the controller pod waits in
  `ContainerCreating`.

```bash
helm install forge-controller oci://ghcr.io/grey-mother/charts/forge-controller \
  --namespace grey-mother --create-namespace \
  --set kafka.brokers=my-kafka.kafka.svc:9092
```

To install from a clone, name an image yourself. The chart's default is the image of its own
release, and a clone has no release:

```bash
helm install forge-controller ./chart/forge-controller --namespace grey-mother \
  --set image.repository=ghcr.io/grey-mother/forge-controller/main --set image.tag=main \
  --set kafka.brokers=my-kafka.kafka.svc:9092
```

The settings you are most likely to change. All of them, with their defaults, are in
[chart/forge-controller/values.yaml](chart/forge-controller/values.yaml).

| Value                                         | Default                          | What it sets                                                                        |
| --------------------------------------------- | -------------------------------- | ----------------------------------------------------------------------------------- |
| `kafka.brokers`                               | none, required                   | Broker addresses (`host:port`): a list, or one comma-separated string.              |
| `global.kafka.brokers`                        | none                             | The same, set once for every Grey-Mother chart by an umbrella chart.                |
| `kafka.groupId`                               | `forge-controller`               | Prefix of the consumer group IDs (`KAFKA_BASE_GROUP_ID`).                           |
| `logLevel`                                    | `info`                           | `LOG_LEVEL`.                                                                        |
| `replicaCount`                                | `1`                              | Number of controller pods.                                                          |
| `jobs.templateConfigMap`, `jobs.templateKey`  | `agent-job-template`, `job.yaml` | Where the Job template is read from.                                                |
| `jobs.ttlSecondsAfterFinished`                | `3600`                           | `K8S_JOB_TTL_AFTER_FINISHED_SECONDS`. Replaces the template's own value.            |
| `runner.maxWorkers`, `runner.retryIntervalMs` | `10`, `15000`                    | `RUNNER_MAX_WORKERS` and `RUNNER_RETRY_INTERVAL_MS`.                                |
| `debugRoutes.enabled`                         | `false`                          | `ENABLE_DEBUG_ROUTES`. For test clusters only.                                      |
| `rbac.create`                                 | `true`                           | Create the Role and RoleBinding. `false`: bind a Role with the same rules yourself. |
| `shutdown.delayMs`, `shutdown.timeoutMs`      | `5000`, `30000`                  | `SERVER_SHUTDOWN_DELAY` and `SERVER_SHUTDOWN_TIMEOUT`.                              |
| `exitOnProcessError`                          | `false`                          | `EXIT_ON_PROCESS_ERROR`.                                                            |
| `extraEnv`                                    | `[]`                             | More environment variables, as Kubernetes `env` entries.                            |
| `resources`                                   | 50m CPU, 128Mi to 256Mi          | The container's requests and limits.                                                |

The pod runs as a non-root user with a read-only file system. Its Kubernetes API token is
limited by the Role in `chart/forge-controller/templates/rbac.yaml` to Jobs, pods and events in
the release's namespace.

**When you add a variable to `src/helpers/env.ts`, add it to
`chart/forge-controller/templates/deployment.yaml` in the same pull request.** Every variable is
required, so a pod started without one exits at once. CI checks this (`chart:lint`).

A release publishes the chart with the release's version, next to the image
(see `.github/workflows/tags.yaml`).

## Environment variables

Validated in `src/helpers/env.ts` using [envalid](https://github.com/af/envalid). The typed `env`
object is inferred directly from the validators, so there is no separate interface to keep in sync.

**All variables are required.** There are no schema defaults — a missing or invalid value makes the
process print a report and exit at import time. Values are supplied by `.env`, which `loadEnv.sh`
generates per environment (see below); the "Local" column shows what `./loadEnv.sh local` writes.

| Variable                        | Type   | Local                    | Description                                                             |
| ------------------------------- | ------ | ------------------------ | ----------------------------------------------------------------------- |
| `CLUSTER`                       | string | `local`                  | Deployment environment. One of: `local`, `staging`, `production`.       |
| `APP_NAME`                      | string | `forge-controller`       | Logical service name, used in logs/metrics.                             |
| `LOG_LEVEL`                     | string | `debug`                  | Pino log verbosity: `trace`, `debug`, `info`, `warn`, `error`, `fatal`. |
| `PORT`                          | int    | `4500`                   | HTTP server port (`3000` in staging/production).                        |
| `HTTP_TIMEOUT`                  | number | `30000`                  | Default HTTP timeout for outbound requests (ms).                        |
| `SERVER_KEEP_ALIVE_TIMEOUT`     | int    | `60000`                  | Node server keep-alive timeout (ms).                                    |
| `SERVER_SHUTDOWN_TIMEOUT`       | int    | `1`                      | Max time to wait for graceful shutdown (ms).                            |
| `SERVER_SHUTDOWN_DELAY`         | int    | `1`                      | Delay before starting graceful shutdown (ms).                           |
| `EXIT_ON_PROCESS_ERROR`         | bool   | `false`                  | Exit on `unhandledRejection` / `uncaughtException`. `false` logs only.  |
| `KAFKA_HOST`                    | string | `<host-ip>:9092`         | Kafka broker. Provided by ArgoCD outside local.                         |
| `KAFKA_ACKS`                    | number | `1`                      | Required acks: `-1` all in-sync replicas, `0` none, `1` leader only.    |
| `KAFKA_BASE_GROUP_ID`           | string | `forge-controller-local` | Consumer group prefix; CI appends the branch slug.                      |
| `KAFKA_SESSION_TIMEOUT`         | number | `9000`                   | Kafka consumer session timeout (ms).                                    |
| `KAFKA_IDLE_HEARTBEAT_INTERVAL` | number | `3000`                   | Kafka consumer heartbeat interval (ms).                                 |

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

### Testing:

```bash
# Unit tests
pnpm unit-tests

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
  integrations/kafka/    # Generic Kafka consumer (station.requested, not wired yet)
  middlewares/           # Error handler, logging, context (assign ctx.context), swagger validator
  servers/
    health/              # /health
  docs/swagger.yaml      # OpenAPI spec
chart/forge-controller/  # Helm chart
loadEnv.sh               # .env generator (with setv)
```
