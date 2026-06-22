#!/usr/bin/env bash
set -euo pipefail

# Start/stop/status/logs for a local 3-node unified-kv cluster.
# Usage:
#   ./scripts/local-cluster.sh {omni|multi} {start|stop|status|logs}
# Examples:
#   ./scripts/local-cluster.sh multi start
#   ./scripts/local-cluster.sh omni logs
#   ./scripts/local-cluster.sh multi stop

BACKEND=${1:-}
ACTION=${2:-start}

source "$HOME/.cargo/env" 2>/dev/null || true
LOG_DIR=/tmp

usage() {
    echo "Usage: $0 {omni|multi} {start|stop|status|logs}"
    exit 1
}

[[ -n "$BACKEND" ]] || usage

case $BACKEND in
    omni|omnipaxos)
        BIN=omnipaxos-server
        LOG_PREFIX=op
        ;;
    multi|multipaxos)
        BIN=multipaxos-server
        LOG_PREFIX=mp
        ;;
    *)
        usage
        ;;
esac

cluster_pids() {
    ps aux | grep "$BIN" | grep -v grep | awk '{print $2}' || true
}

case $ACTION in
    start)
        echo "Building $BIN..."
        cargo build --bin "$BIN"

        echo "Stopping any running $BIN processes..."
        for pid in $(cluster_pids); do
            kill "$pid" 2>/dev/null || true
        done
        sleep 1

        echo "Starting 3-node $BIN cluster..."
        for i in 0 1 2; do
            RUST_LOG=info nohup ./target/debug/$BIN --config configs/server-$i.json \
                > "$LOG_DIR/${LOG_PREFIX}${i}.log" 2>&1 < /dev/null &
        done

        sleep 3
        echo "Running $BIN processes:"
        cluster_pids | sed 's/^/  pid /'
        ;;

    stop)
        echo "Stopping $BIN cluster..."
        for pid in $(cluster_pids); do
            kill "$pid" 2>/dev/null || true
        done
        sleep 1
        echo "done"
        ;;

    status)
        echo "$BIN processes:"
        cluster_pids | sed 's/^/  pid /'
        if [[ -z "$(cluster_pids)" ]]; then
            echo "  (none)"
        fi
        ;;

    logs)
        echo "=== $BIN logs ==="
        tail -n 30 "$LOG_DIR/${LOG_PREFIX}0.log" "$LOG_DIR/${LOG_PREFIX}1.log" "$LOG_DIR/${LOG_PREFIX}2.log" 2>/dev/null || true
        ;;

    *)
        usage
        ;;
esac
