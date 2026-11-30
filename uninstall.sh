#!/bin/sh
set -eu
cd "$(dirname "$0")"
python3 scripts/manager.py uninstall
