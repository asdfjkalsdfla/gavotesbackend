#!/usr/bin/env bash
# Shared helper to load project-root .env and enforce required environment variables.

_GAVOTE_ENV_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [ -f "${_GAVOTE_ENV_DIR}/.env" ]; then
    set -a
    # shellcheck disable=SC1091
    source "${_GAVOTE_ENV_DIR}/.env"
    set +a
fi

require_env() {
    local var_name="$1"
    if [ -z "${!var_name:-}" ]; then
        echo "Error: Required environment variable '${var_name}' is not set." >&2
        echo "Set it in your shell or in ${_GAVOTE_ENV_DIR}/.env (see .env.example)." >&2
        exit 1
    fi
}
