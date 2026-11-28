#!/usr/bin/env bash
# Runs once when the Codespace / dev container is created.
set -euo pipefail
cd "$(dirname "$0")/.."
make env
make bootstrap
