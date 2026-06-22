# Makefile for unified-kv local testing
# Requires Rust/Cargo in $HOME/.cargo/env

SHELL      := /bin/bash
CARGO      := source $(HOME)/.cargo/env && cargo
CONFIG_DIR := configs
LOG_DIR    := /tmp
CLIENT     := ./target/debug/client
CLIENT_CFG := $(CONFIG_DIR)/client.json

.PHONY: all build clean cluster-multi cluster-omni cluster-stop logs \
        client-ping client-demo client status

all: build

build:
	$(CARGO) build --workspace

clean:
	$(CARGO) clean

# ---------------------------------------------------------------------------
# Multi-Paxos cluster
# ---------------------------------------------------------------------------
cluster-multi: cluster-stop build
	@mkdir -p $(LOG_DIR)
	RUST_LOG=info sh -c 'nohup ./target/debug/multipaxos-server --config $(CONFIG_DIR)/server-0.json > $(LOG_DIR)/mp0.log 2>&1 < /dev/null &'
	RUST_LOG=info sh -c 'nohup ./target/debug/multipaxos-server --config $(CONFIG_DIR)/server-1.json > $(LOG_DIR)/mp1.log 2>&1 < /dev/null &'
	RUST_LOG=info sh -c 'nohup ./target/debug/multipaxos-server --config $(CONFIG_DIR)/server-2.json > $(LOG_DIR)/mp2.log 2>&1 < /dev/null &'
	@echo "Multi-Paxos cluster started; logs: $(LOG_DIR)/mp*.log"
	@sleep 3
	@ps aux | grep multipaxos-server | grep -v grep || true

# ---------------------------------------------------------------------------
# OmniPaxos cluster
# ---------------------------------------------------------------------------
cluster-omni: cluster-stop build
	@mkdir -p $(LOG_DIR)
	RUST_LOG=info sh -c 'nohup ./target/debug/omnipaxos-server --config $(CONFIG_DIR)/server-0.json > $(LOG_DIR)/op0.log 2>&1 < /dev/null &'
	RUST_LOG=info sh -c 'nohup ./target/debug/omnipaxos-server --config $(CONFIG_DIR)/server-1.json > $(LOG_DIR)/op1.log 2>&1 < /dev/null &'
	RUST_LOG=info sh -c 'nohup ./target/debug/omnipaxos-server --config $(CONFIG_DIR)/server-2.json > $(LOG_DIR)/op2.log 2>&1 < /dev/null &'
	@echo "OmniPaxos cluster started; logs: $(LOG_DIR)/op*.log"
	@sleep 3
	@ps aux | grep omnipaxos-server | grep -v grep || true

# ---------------------------------------------------------------------------
# Stop all consensus servers
# ---------------------------------------------------------------------------
cluster-stop:
	-@for pid in $$(ps aux | grep -E 'omnipaxos-server|multipaxos-server' | grep -v grep | awk '{print $$2}'); do \
		kill $$pid 2>/dev/null; \
	done
	rm -f /tmp/mp*.log /tmp/op*.log 
	@sleep 1
	@echo "stopped consensus servers"

# ---------------------------------------------------------------------------
# Status and logs
# ---------------------------------------------------------------------------
status:
	@echo "Multi-Paxos:"
	@ps aux | grep multipaxos-server | grep -v grep || echo "  (none)"
	@echo "OmniPaxos:"
	@ps aux | grep omnipaxos-server | grep -v grep || echo "  (none)"

logs:
	@echo "=== OmniPaxos logs ==="
	@tail -n 20 $(LOG_DIR)/op0.log $(LOG_DIR)/op1.log $(LOG_DIR)/op2.log 2>/dev/null || true
	@echo ""
	@echo "=== Multi-Paxos logs ==="
	@tail -n 20 $(LOG_DIR)/mp0.log $(LOG_DIR)/mp1.log $(LOG_DIR)/mp2.log 2>/dev/null || true

# ---------------------------------------------------------------------------
# Client helpers
# ---------------------------------------------------------------------------
client-ping:
	$(CLIENT) --config $(CLIENT_CFG) ping

client-demo:
	$(CLIENT) --config $(CLIENT_CFG) put k1 v1
	$(CLIENT) --config $(CLIENT_CFG) get k1
	$(CLIENT) --config $(CLIENT_CFG) del k1
	$(CLIENT) --config $(CLIENT_CFG) get k1

# Usage: make client ARGS="put foo bar"
client:
	$(CLIENT) --config $(CLIENT_CFG) $(ARGS)
