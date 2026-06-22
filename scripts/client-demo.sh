#!/usr/bin/env bash
set -euo pipefail

# Run a simple client demo against a running unified-kv cluster.
# The client will follow NotLeader redirects automatically.

CLIENT=./target/debug/client
CFG=configs/client.json

if [[ ! -x "$CLIENT" ]]; then
    echo "Client binary not found. Run: make build"
    exit 1
fi

run() {
    echo "\$ $CLIENT --config $CFG $*"
    $CLIENT --config "$CFG" "$@"
}

echo "=== Client demo ==="
run ping
run put k1 v1
run get k1
run del k1
run get k1
