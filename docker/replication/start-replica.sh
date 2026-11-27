#!/bin/bash
set -euo pipefail

mkdir -p "$PGDATA"
chown postgres:postgres "$PGDATA"
chmod 700 "$PGDATA"

if [ ! -s "$PGDATA/PG_VERSION" ]; then
    if [ -n "$(ls -A "$PGDATA")" ]; then
        echo "Replica directory is not empty. Inspect it before retrying."
        exit 1
    fi

    gosu postgres pg_basebackup \
        -h postgres \
        -U replicator \
        -D "$PGDATA" \
        -Fp -Xs -P -R
fi

if [ ! -f "$PGDATA/standby.signal" ]; then
    echo "standby.signal is missing. Refusing to start as primary."
    exit 1
fi

exec gosu postgres postgres