#!/usr/bin/env bash
# Wrapper around `databricks bundle` that wires the EventHub LISTEN connection
# string (and topic name) into bundle variables.
#
# Reads config from the project-local .env only.
#
# Usage (from anywhere):
#   ./scripts/bundle.sh validate
#   ./scripts/bundle.sh deploy
#   ./scripts/bundle.sh run pipeline_ingest_eventhub
#   ./scripts/bundle.sh run pipeline_bronze_to_gold
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
ENV_FILE="$PROJECT_DIR/.env"

if [[ ! -f "$ENV_FILE" ]]; then
  echo "error: $ENV_FILE not found" >&2
  exit 1
fi

set -a
# shellcheck disable=SC1091
source "$ENV_FILE"
set +a

export BUNDLE_VAR_eh_connection_string="${EVENTHUB_READ_CONNECTION_STRING:?set EVENTHUB_READ_CONNECTION_STRING in $ENV_FILE}"
export BUNDLE_VAR_eh_name="${EVENTHUB_NAME:-orders}"

cd "$PROJECT_DIR"
exec databricks bundle "$@" -t sandpit -p sandpit
