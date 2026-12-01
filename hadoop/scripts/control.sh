#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
exec "${SMARTCITY_PYTHON:-python3}" -m hadoop.cluster "$@"
