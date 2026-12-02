#!/bin/sh
# Private encrypted backups. Does not delete existing backups or source media.
set -eu
cd "$(dirname "$0")/.."
exec 9>runtime/host/backup.lock
flock -n 9 || exit 0
exec nice -n 10 python3 scripts/manager.py backup
