#!/bin/bash
set -euo pipefail

BASE_DIR="$(cd "$(dirname "$0")" && pwd)"
COMPOSE_FILE="$BASE_DIR/dependencies/docker-compose.yaml"
ENV_FILE="$BASE_DIR/../.env"
RUN_APP=false
DOCKER_IMAGE=""

parse_args() {
  echo "🔍 Parsing arguments: $*"

  while [[ $# -gt 0 ]]; do
    case "$1" in
      --app-image)
        shift
        if [[ -z "${1:-}" ]]; then
          echo "⚠️  --app-image provided but no image name supplied. Skipping app deployment."
          RUN_APP=false
          return
        fi

        DOCKER_IMAGE="$1"
        RUN_APP=true
        echo "✔️  App image detected: $DOCKER_IMAGE"
        shift
        ;;

      *)
        echo "ℹ️  Unknown argument ignored: $1"
        shift
        ;;
    esac
  done

  if [ "$RUN_APP" = false ]; then
    echo "ℹ️  No app image provided — infra only mode"
  fi
}

create_kafka_topic() {
  local topic_name="$1"
  local partitions="${2:-1}"

  if [ -z "$topic_name" ]; then
    echo "Usage: create_kafka_topic <topic_name> [partitions]"
    return 1
  fi

  echo
  echo "✅ Setting up Kafka topic '$topic_name' with $partitions partition(s)..."
  echo

  docker exec kafka bash -lc "/opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:29092 \
    --create \
    --topic '${topic_name}' \
    --partitions ${partitions} \
    --replication-factor 1 \
    --if-not-exists"
}

load_env_file() {
  local env_file="${1:-.env}"  # default to .env if not provided

  if [ -f "$env_file" ]; then
    echo "🔑 Loading environment variables from $env_file"
    set -a                # automatically export all variables
    source "$env_file"    # load the file
    set +a
  else
    echo "⚠️  No $env_file file found"
  fi
}

spin_devstack() {
  local compose_file="$1"

  echo "🔧 Spinning up devstack..."
  echo

  docker compose -f "$compose_file" up -d

  echo ""
  echo "🚀 Services are starting... here’s what’s available:"
  echo ""
  echo "+--------------------+--------------------------------------+----------------------------------+"
  echo "| Service            | Endpoint                             | Description                      |"
  echo "+--------------------+--------------------------------------+----------------------------------+"
  echo "| Kafka              | localhost:9092                       | Main Kafka broker endpoint       |"
  echo "| Kafka UI           | localhost:8080                       | Web UI for managing Kafka topics |"
  echo "+--------------------+--------------------------------------+----------------------------------+"
  echo ""
  echo "💡 Tip: Use 'docker compose logs -f' to watch logs or 'docker compose ps' to check status."
  echo ""

  echo
  echo "📦 Container statuses:"
  echo

  docker compose -f "$compose_file" ps
}

# Used by integration-tests stage in the Backend-CI workflow
run_app_if_needed() {
  if [ "$RUN_APP" != true ]; then
    echo
    echo "ℹ️  RUN_APP=false → skipping app container..."
    return
  fi

  echo
  echo "🏃  Starting app container using image '$DOCKER_IMAGE'..."

  sleep 10

  if docker ps -a --format '{{.Names}}' | grep -q "^${APP_NAME}$"; then
    echo "🧹  Removing existing container '$APP_NAME'..."

    docker rm -f "$APP_NAME" >/dev/null 2>&1 || true
  fi

  echo "ℹ️  Running container with .env file..."

  docker run -d \
    --name "$APP_NAME" \
    --env-file "$ENV_FILE" \
    --network host \
    "$DOCKER_IMAGE"

  if [ $? -eq 0 ]; then
    echo "💤  Sleeping for 15 seconds to ensure consumers have joined their consumer group…"

    sleep 15

    echo "🐳  App started successfully as '$APP_NAME'..."
    echo
  else
    echo "❌ Failed to start app container..."
    echo
  fi
}

parse_args "$@"
load_env_file "$ENV_FILE"
spin_devstack "$COMPOSE_FILE"
run_app_if_needed