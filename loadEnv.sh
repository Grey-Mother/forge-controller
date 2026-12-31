#!/bin/bash

set -eEuo pipefail
trap 'echo "❌ Error on line $LINENO: command exited with status $?" >&2' ERR

setv() {
  local key
  local value
  local kv

  if [ $# -ne 1 ]; then
    echo "setv requires exactly one argument: KEY=VALUE" >&2
    return 1
  fi

  kv="$1"
  if ! printf '%s' "$kv" | grep -q '='; then
    echo "setv requires KEY=VALUE" >&2
    return 1
  fi
  key="${kv%%=*}"
  value="${kv#*=}"

  export "$kv"
  echo "$kv"

  if [ -f "$FILE" ] && grep -qE "^${key}=" "$FILE"; then
    # Escape sed-sensitive chars in value (BSD sed compatible)
    local escaped
    escaped=$(printf '%s' "$value" | sed -e 's/[&/]/\\&/g')
    sed -i '' -e "s|^${key}=.*$|${key}=${escaped}|g" "$FILE"
  else
    printf '%s=%s\n' "$key" "$value" >> "$FILE"
  fi

  # Mirror to YAML file as KEY: "VALUE" - Used by the push pipeline to override env variables
  if [ -n "${YAML_FILE:-}" ]; then
    # Escape for YAML (backslashes, then double quotes), then quote
    local yaml_value line sed_line
    yaml_value=${value//\\/\\\\}
    yaml_value=${yaml_value//\"/\\\"}
    line="${key}: \"${yaml_value}\""

    if [ -f "$YAML_FILE" ] && grep -q "^${key}:" "$YAML_FILE"; then
      # Escape for sed replacement (& and /)
      sed_line=${line//\//\\/}
      sed_line=${sed_line//&/\\&}
      sed -i '' -e "s|^${key}:.*$|${sed_line}|g" "$YAML_FILE"
    else
      printf '%s\n' "$line" >> "$YAML_FILE"
    fi
  fi
}

get_app_url() {
  # if CI is true, we are in a CI/CD pipeline -We need to use the branch name to get the app url.
  if [ "${CI:-}" = "true" ]; then
    # BRANCH_NAME already exists as part of the reusable flow environment
    # The type of ref that triggered the workflow run
    if [ "$ENV" = "local" ]; then
      APP_URL="http://$HOST_IP:$PORT"
    elif [ "$GITHUB_REF_TYPE" = "tag" ]; then
      APP_URL="http://$APP_NAME.production-platform"
    elif [ "$BRANCH_NAME" = "main" ] || [ "$BRANCH_NAME" = "master" ]; then
      APP_URL="http://$APP_NAME.staging-platform"
    else
      # Branch deployments in staging. CI exports CI_APP_NAME with the real
      # k8s release name (branch slugified, truncated + hashed) - BRANCH_NAME as-is
      # is wrong for slashed/long branches. Unset under set -u = loud failure.
      APP_URL="http://$CI_APP_NAME.staging-platform"
    fi

    echo "$APP_URL"
  else
    # Non-CI environments default to localhost URL
    echo "http://$HOST_IP:$PORT"
  fi
}

get_consumer_group_id() {
  if [ "${CI:-}" = "true" ]; then
    if [ "$GITHUB_REF_TYPE" = "tag" ] || [ "$BRANCH_NAME" = "main" ] || [ "$BRANCH_NAME" = "master" ]; then
      BASE_GROUP_ID="$APP_NAME"
    else
      BASE_GROUP_ID="$APP_NAME-$CI_BRANCH_SLUG"
    fi
    echo "$BASE_GROUP_ID"
  else
    echo "$APP_NAME-local"
  fi
}

create_dotenv() {
  # Backup and DELETE existing .env
  if [ -f "$FILE" ]; then
    rm -f "$FILE"
    echo "🗑  Deleted old .env"
  fi

  # DELETE existing .env.yaml
  if [ -f "$YAML_FILE" ]; then
    rm -f "$YAML_FILE"
    echo "🗑  Deleted old .env.yaml"
  fi

  echo "🚀  Generating $FILE for environment: $ENV"
  echo

  # Helpful header (first write creates the file)
  {
    echo "# Auto-generated on $(date -u +"%Y-%m-%dT%H:%M:%SZ")"
    echo "# Environment:  $ENV"
    echo
    echo "# ===== Common Settings (shared across environments) ====="
  } > "$FILE"

  # Initialize YAML file as empty
  : > "$YAML_FILE"
}

get_ip_with_ifconfig() {
  local machine_ip

  # Try extracting the IP from WiFi (en0 on macOS)
  machine_ip="$(
    (ifconfig en0 2>/dev/null || true) \
      | grep 'inet ' \
      | cut -d' ' -f2
  )"

  if [ -z "$machine_ip" ]; then
    # Handle if working on LAN / other interfaces
    machine_ip="$(
      ifconfig 2>/dev/null \
        | grep -Eo 'inet (addr:)?([0-9]+\.){3}[0-9]+' \
        | grep -Eo '([0-9]+\.){3}[0-9]+' \
        | grep -v '^127\.0\.0\.1$' \
        | head -n 1
    )"
  fi

  echo "$machine_ip"
}

get_ip_with_iproute() {
  local machine_ip=""

  # Try specific interface first (replace w/ your Wi-Fi interface if needed)
  if ip addr show wlp2s0 >/dev/null 2>&1; then
    machine_ip="$(
      ip -4 addr show wlp2s0 \
        | grep -oP '(?<=inet\s)\d+(\.\d+){3}'
    )"
  fi

  # Fallback: find the first non-loopback IPv4 on any interface
  if [ -z "$machine_ip" ]; then
    machine_ip="$(
      ip -4 addr show \
        | grep -oP '(?<=inet\s)\d+(\.\d+){3}' \
        | grep -v '^127\.' \
        | head -n 1
    )"
  fi

  echo "$machine_ip"
}

get_ip() {
  if command -v ip >/dev/null 2>&1; then
    get_ip_with_iproute
  else
    get_ip_with_ifconfig
  fi
}

get_env() {
  # Capture arg with a default to avoid unbound-variable under `set -u`
  arg=${1-}

  if [ -z "$arg" ]; then
    printf "⚠️  No environment provided; defaulting to 'local'\n" >&2
    printf "%s" "local"
  else
    # Normalize arg (strip CR, lowercase)
    printf "%s" "$arg" | tr -d '\r' | tr '[:upper:]' '[:lower:]'
  fi
}

ENV="$(get_env "${1-}")"
FILE=".env"
YAML_FILE=".env.yaml"

create_dotenv

# Common block (edit once, shared by all envs)
setv APP_NAME=forge-controller
setv HTTP_TIMEOUT=30000
setv SERVER_KEEP_ALIVE_TIMEOUT=60000
setv HOST_IP="$(get_ip)"
setv KAFKAJS_NO_PARTITIONER_WARNING=1
setv KAFKA_BASE_GROUP_ID="$(get_consumer_group_id)"
setv KAFKA_STATION_REQUESTED_TOPIC=forge.station.requested # Topic the runner consumes; one message asks for one worker Job
setv KAFKA_STATION_COMMANDS_TOPIC=forge.station.commands # Topic of the commands for running workers; a stop deletes the worker Job of its run
setv EXIT_ON_PROCESS_ERROR=false # true exits on an unhandledRejection or uncaughtException; see src/app.ts
setv K8S_NAMESPACE=grey-mother # Namespace the worker Jobs run in; the controller's Role is scoped to it
setv K8S_LABEL_PREFIX=forge # Prefix of the worker Job label keys (<prefix>/managed-by, <prefix>/run-id, ...)
setv K8S_MANAGED_BY_LABEL=runner-controller # Value of the <prefix>/managed-by label on worker Jobs
setv K8S_JOB_TTL_AFTER_FINISHED_SECONDS=3600 # Kubernetes deletes a finished Job (and its pod) after this
setv K8S_JOB_TEMPLATE_PATH=/etc/forge/job-template/job.yaml # Worker Job template, mounted from the forge-worker-job-template ConfigMap
setv K8S_REQUEST_TIMEOUT_MS=10000 # Kubernetes API timeout for creating, reading, listing and deleting worker Jobs; a timeout is an ordinary error and is retried
setv RUNNER_MAX_WORKERS=10 # runner.concurrency.max_workers: a Job is created only while fewer worker Jobs run
setv RUNNER_RETRY_INTERVAL_MS=15000 # runner.concurrency.retry_interval: sleep between capacity checks when full, between ticket checks when forge-api does not answer, and before the next ticket check when the budget check does not allow
setv RUNNER_JOB_ACTIVE_DEADLINE_SECONDS=3600 # activeDeadlineSeconds on worker Jobs: a pod that never starts fails after this instead of holding a worker slot
setv RUNNER_OLDER_JOB_WAIT_MS=150000 # Longest wait for a ticket's older worker Job and its pod to be gone before a new run's Job; keep it a little above the worker pod's grace period (120 s)
setv RUNNER_STATION_CONSUMER_ENABLED=false # Consume station.requested: check the ticket, check the budget, wait for capacity, create the worker Job, commit
setv RUNNER_COMMAND_CONSUMER_ENABLED=true # Consume the station commands; the topic must exist, or the controller does not start
setv RUNNER_BUDGET_CHECK_ENABLED=false # After the ticket check, ask forge-api's GET /v1/budget and wait while it is not allowed; keep false until forge-api serves it (GM-035)
setv FORGE_API_URL=http://greymother-api # The forge API's base URL; the ticket check calls GET /v1/tickets/{id}, the budget check GET /v1/budget
setv FORGE_API_TIMEOUT_MS=5000 # forge-api request timeout; a timeout counts as no answer and is retried
setv KAFKA_ACKS=1 # Control the number of required acks. -1 = all insync replicas must acknowledge (default), 0 = no acknowledgments, 1 = only waits for the leader to acknowledge

# Env-specific blocks (only what differs)
case "$ENV" in
  local)
    {
      echo
      echo "# ===== Local Overrides ====="
    } >> "$FILE"
    setv CLUSTER=local
    setv PORT=4500
    setv KAFKA_HOST="$HOST_IP:9092" # Used only for local runs, since KAFKA_HOST is provided at ArgoCD level
    setv KAFKA_SESSION_TIMEOUT=30000
    setv KAFKA_IDLE_HEARTBEAT_INTERVAL=10000
    setv SERVER_SHUTDOWN_TIMEOUT=1
    setv SERVER_SHUTDOWN_DELAY=1
    setv LOG_LEVEL=debug
    setv K8S_IN_CLUSTER=false # Uses KUBECONFIG below
    setv KUBECONFIG=./local/kind.kubeconfig # The kind cluster from ./scripts/kind.sh, whatever kubectl's current context is
    setv K8S_JOB_TEMPLATE_PATH=./local/worker-job-template.yaml # Local-only template; no ConfigMap mount locally
    setv FORGE_API_URL="http://$HOST_IP:4600" # A forge API running locally
    setv ENABLE_DEBUG_ROUTES=true
    ;;

  staging)
    {
      echo
      echo "# ===== Staging Overrides ====="
    } >> "$FILE"
    setv CLUSTER=staging
    setv PORT=3000
    setv KAFKA_SESSION_TIMEOUT=30000
    setv KAFKA_IDLE_HEARTBEAT_INTERVAL=10000
    setv SERVER_SHUTDOWN_TIMEOUT=30000
    setv SERVER_SHUTDOWN_DELAY=5000
    setv LOG_LEVEL=info
    setv K8S_IN_CLUSTER=true
    setv ENABLE_DEBUG_ROUTES=true
    ;;

  production)
    {
      echo
      echo "# ===== Production Overrides ====="
    } >> "$FILE"
    setv CLUSTER=production
    setv PORT=3000
    setv KAFKA_SESSION_TIMEOUT=30000
    setv KAFKA_IDLE_HEARTBEAT_INTERVAL=10000
    setv SERVER_SHUTDOWN_TIMEOUT=30000
    setv SERVER_SHUTDOWN_DELAY=5000
    setv LOG_LEVEL=info
    setv K8S_IN_CLUSTER=true
    setv ENABLE_DEBUG_ROUTES=false
    ;;

  *)
    echo "Unknown environment: $ENV"
    echo "Valid options: local, staging, production"
    exit 1
    ;;
esac

setv APP_URL="$(get_app_url)"

echo
echo "🎉  .env file created successfully for $ENV environment!"
