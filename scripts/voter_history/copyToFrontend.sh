#!/usr/bin/env bash
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/_load_env.sh"

FRONTEND_HISTORY_DIR="${GAVOTE_FRONTEND_HISTORY_DIR:-../frontendHistory}"

# rm -rf "${FRONTEND_HISTORY_DIR}/src/content/counties/"*
# cp -rf data/voterHistory/counties/* "${FRONTEND_HISTORY_DIR}/src/content/counties/."

rm -rf "${FRONTEND_HISTORY_DIR}/src/content/elections/"*
cp -rf data/voterHistory/elections/* "${FRONTEND_HISTORY_DIR}/src/content/elections/."
