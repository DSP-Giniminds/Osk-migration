# mm2_migrate.py — Kafka OSK → Confluent Platform Migration via MirrorMaker2

> **Production-grade, fully automated** Kafka topic migration using MirrorMaker2 with zero-prefix replication, systemd service management, and smart polling verification.

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Prerequisites](#prerequisites)
- [Repository Structure](#repository-structure)
- [Configuration](#configuration)
- [Usage](#usage)
- [How It Works — Step by Step](#how-it-works--step-by-step)
- [Expected Output](#expected-output)
- [Monitoring](#monitoring)
- [Troubleshooting](#troubleshooting)
- [Customisation](#customisation)
- [Security Notes](#security-notes)
- [Contributing](#contributing)
- [License](#license)

---

## Overview

`mm2_migrate.py` automates the end-to-end migration of Apache Kafka topics from an **Open-Source Kafka (OSK)** cluster to a **Confluent Platform (CP)** cluster using **MirrorMaker2 (MM2)**. It handles everything in a single command:

-  Pre-flight connectivity validation
-  MM2 properties file generation (`IdentityReplicationPolicy` — no topic prefix)
-  systemd service creation with auto-restart
-  Smart topic-parity polling (not arbitrary sleep)
-  Final verification gate before declaring success
-  Continuous real-time sync left running post-migration

**No external Python libraries required** — uses only the standard library (`os`, `subprocess`, `argparse`, `time`).

---

## Architecture

```
┌─────────────────────┐         MirrorMaker2          ┌─────────────────────────┐
│   Source Cluster    │  ──────────────────────────►  │   Target Cluster        │
│   Apache Kafka      │     (continuous replication)   │   Confluent Platform    │
│   (OSK)             │                                │   (CP)                  │
│   172.28.243.128    │                                │   172.28.251.64         │
└─────────────────────┘                                └─────────────────────────┘
          ▲                                                        ▲
          │                                                        │
          └──────────────── mm2_migrate.py ───────────────────────┘
                         (orchestration layer)
                         managed by systemd
```

**Flow:**
1. Producers write to OSK
2. MM2 reads from OSK → writes to CP
3. Topics created automatically on CP (identical names, no prefix)
4. Consumers switch to CP after validation passes
5. MM2 keeps running for real-time sync until deliberate cutover

---

## Prerequisites

| Requirement | Detail |
|---|---|
| OS | Linux (RHEL / CentOS / Ubuntu 20.04+) |
| Python | 3.6 or higher |
| Confluent Platform | Installed at `KAFKA_HOME` or `/opt/confluent/confluent-7.9.5` |
| Permissions | Root or `sudo` (writes to `/etc/systemd/system/`) |
| Network | TCP port `9092` reachable from MM2 host to both OSK and CP brokers |
| systemd | Must be the init system |

---

## Repository Structure

```
.
├── mm2_migrate.py       # Main automation script
├── mm2_global.conf      # Centralised cluster configuration
└── README.md            # This file
```

---

## Configuration

Edit `mm2_global.conf` before running the migration. This is the single source of truth for all environment parameters.

```ini
# =========================
# Kafka Path
# =========================
KAFKA_HOME=/opt/confluent/confluent-7.9.5

# =========================
# Source Cluster (OSK)
# =========================
OSK_BOOTSTRAP_SERVERS=172.28.243.128:9092

# =========================
# Target Cluster (CP)
# =========================
CP_BOOTSTRAP_SERVERS=172.28.251.64:9092

# =========================
# Optional
# =========================
TOPICS=.*
TASKS_MAX=4
```

| Parameter | Description |
|---|---|
| `KAFKA_HOME` | Confluent Platform install path. Must contain `bin/` with `kafka-topics` and `connect-mirror-maker`. |
| `OSK_BOOTSTRAP_SERVERS` | Source broker address(es). Comma-separated for multi-broker: `host1:9092,host2:9092` |
| `CP_BOOTSTRAP_SERVERS` | Target broker address(es). |
| `TOPICS` | Java regex for topic selection. `.*` = all topics. Narrow scope e.g. `orders\|payments` |
| `TASKS_MAX` | Parallel replication threads. Rule of thumb: `total_partitions / 10` |

> **Note:** `mm2_migrate.py` accepts `--osk-ip` and `--cp-ip` as CLI arguments. The config file values are used to populate a wrapper script (see [Usage](#usage)).

---

## Usage

### Quick Start

```bash
# Clone the repo
git clone https://github.com/<your-org>/mm2-kafka-migration.git
cd mm2-kafka-migration

# Run as root (required for systemd)
sudo python3 mm2_migrate.py \
    --osk-ip 172.28.243.128 \
    --cp-ip  172.28.251.64
```

### Recommended — Wrapper Script

Create `run_migration.sh` to drive the script directly from `mm2_global.conf`:

```bash
#!/bin/bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/mm2_global.conf"

OSK_IP="${OSK_BOOTSTRAP_SERVERS%%:*}"
CP_IP="${CP_BOOTSTRAP_SERVERS%%:*}"
export KAFKA_HOME

echo "[INFO] Starting migration: OSK=$OSK_IP  CP=$CP_IP"

sudo python3 "${SCRIPT_DIR}/mm2_migrate.py" \
    --osk-ip "$OSK_IP" \
    --cp-ip  "$CP_IP" \
    | tee /var/log/mm2-migration-$(date +%Y%m%d-%H%M%S).log
```

```bash
chmod +x run_migration.sh
./run_migration.sh
```

### CLI Arguments

| Argument | Required | Description |
|---|---|---|
| `--osk-ip` | Yes | IP address of the source OSK Kafka broker |
| `--cp-ip` | Yes | IP address of the target Confluent Platform broker |

---

## How It Works — Step by Step

The script executes in a strict linear sequence. Any failure raises an exception and exits immediately.

```
main()
  │
  ├─ Step 1 → detect_kafka()          Resolve KAFKA_HOME from env or filesystem
  │
  ├─ Step 2 → get_topics(osk)         Pre-flight: confirm OSK is reachable, fetch topic list
  │
  ├─ Step 3 → create_mm2_config()     Write /tmp/mm2.properties with IdentityReplicationPolicy
  │
  ├─ Step 4 → create_service()        Write systemd unit + daemon-reload
  │
  ├─ Step 5 → start_mm2()             systemctl enable + restart
  │
  ├─ Step 6 → wait_for_replication()  Poll every 10s; compare OSK vs CP topic sets
  │
  ├─ Step 7 → verify()                Final topic-set assertion gate
  │
  └─ EXIT: MM2 still running — real-time sync active
```

### Key Design Decisions

**`IdentityReplicationPolicy`** — prevents MM2 from prefixing topic names with the source cluster alias. Without this, `orders` would become `osk.orders` on CP.

```properties
replication.policy.class=org.apache.kafka.connect.mirror.IdentityReplicationPolicy
```

**Smart polling** — `wait_for_replication()` fetches live topic lists from both clusters on every cycle and compares them as Python sets. It does not sleep for a fixed duration.

**Idempotent execution** — `systemctl restart` is used (not `start`), so re-running the script on a host that already has MM2 running cleanly restarts it with the latest config.

**Generated MM2 config** (`/tmp/mm2.properties`) includes:

```properties
sync.topic.configs.enabled=true      # Replicates topic-level settings (retention, etc.)
sync.group.offsets.enabled=true      # Syncs consumer group offsets to CP
emit.checkpoints.enabled=true        # Enables lag tracking across clusters
emit.heartbeats.enabled=true         # MM2 health monitoring
```

---

## Expected Output

```
[INFO] STEP 1: Pre-checks
[INFO] STEP 2: Create MM2 Config
[INFO] MM2 config created at /tmp/mm2.properties
[INFO] STEP 3: Create Service
[INFO] Systemd service created
[INFO] STEP 4: Start MM2
[INFO] MM2 service started
[INFO] STEP 5: Wait for Replication
[INFO] Waiting for topic replication (smart mode)...
[INFO] Still replicating... Missing: {'orders', 'payments', 'inventory'}
[INFO] Still replicating... Missing: {'inventory'}
[INFO] All topics replicated
[INFO] STEP 6: Verify Migration
[INFO] Verification successful. All topics present
[INFO] MIGRATION COMPLETED — MM2 STILL RUNNING (REAL-TIME SYNC ACTIVE)
```

---

## Monitoring

### Service Status

```bash
# Check if MM2 is running
systemctl status mm2-migration

# Stream live MM2 logs
journalctl -u mm2-migration -f

# View last 100 log lines
journalctl -u mm2-migration -n 100
```

### Topic Verification

```bash
# List topics on CP (target)
kafka-topics --bootstrap-server 172.28.251.64:9092 --list

# List topics on OSK (source)
kafka-topics --bootstrap-server 172.28.243.128:9092 --list

# View MM2 internal operational topics
kafka-topics --bootstrap-server 172.28.251.64:9092 --list | grep mm2
```

### Consumer Lag

```bash
# Check consumer group lag on CP
kafka-consumer-groups \
    --bootstrap-server 172.28.251.64:9092 \
    --describe --all-groups
```

### Stopping MM2 (Post-Cutover)

Stop MM2 only after all producers and consumers are confirmed on CP and the observation window has passed.

```bash
systemctl stop mm2-migration
systemctl disable mm2-migration
```

---

## Troubleshooting

| Error | Cause | Fix |
|---|---|---|
| `Exception: Kafka not found` | `KAFKA_HOME` not set and default paths don't exist | `export KAFKA_HOME=/opt/confluent/confluent-7.9.5` |
| `Command failed: kafka-topics --list` | Broker unreachable on port 9092 | `nc -zv <broker-ip> 9092` — check firewall rules |
| `Permission denied /etc/systemd/system/` | Not running as root | Re-run with `sudo` |
| `Timeout: Replication not completed` | MM2 started but topics not appearing within 600s | `journalctl -u mm2-migration -f` — check for broker connectivity or disk space issues |
| Topics appear with `osk.` prefix | `IdentityReplicationPolicy` not applied | Verify `/tmp/mm2.properties` contains the policy class; delete and re-run |
| `Verification failed. Missing topics` | Race condition between poll success and final verify | Re-run the script; investigate CP broker stability |
| MM2 service restarts repeatedly | JVM heap exhausted or wrong binary path | Check `journalctl` output; verify `$KAFKA_HOME/bin/connect-mirror-maker` exists |

---

## Customisation

### Filter Specific Topics

Modify `osk->cp.topics` in `create_mm2_config()`:

```python
# Only orders and payments topics
osk->cp.topics = orders.*|payments.*

# Everything except test topics
osk->cp.topics = (?!test).*
```

### Increase Parallelism

For clusters with >100 total partitions, increase `tasks.max`:

```python
# In create_mm2_config(), update:
tasks.max = 8    # recommended: total_partitions / 10
```

### Extend the Replication Timeout

```python
# In main(), change the wait call to:
wait_for_replication(kafka_bin, osk_addr, cp_addr, timeout=1800)  # 30 minutes
```

### Multi-Broker Support

Pass comma-separated bootstrap servers:

```bash
sudo python3 mm2_migrate.py \
    --osk-ip "172.28.243.128:9092,172.28.243.129:9092" \
    --cp-ip  "172.28.251.64:9092,172.28.251.65:9092"
```

---

## Security Notes

The default configuration is designed for trusted internal networks. For production hardening:

- **Authentication** — Add `sasl.mechanism` and JAAS config to `/tmp/mm2.properties` for SASL/PLAIN or SCRAM-SHA-256
- **Encryption** — Set `security.protocol=SASL_SSL` and provide keystore/truststore paths
- **Service user** — Change `User=root` in the systemd unit to a dedicated `kafka` service account
- **Config location** — Move `/tmp/mm2.properties` to `/etc/kafka/mm2.properties` with `chmod 640`
- **Credentials** — Inject secrets via environment variables or a secrets manager rather than plaintext config

---

## Contributing

1. Fork the repository
2. Create a feature branch: `git checkout -b feature/your-improvement`
3. Commit your changes: `git commit -m "Add: description of change"`
4. Push and open a Pull Request

Please include a description of the problem solved and test results against both a single-node and multi-node cluster where applicable.

---

## License

This project is licensed under the MIT License. See `LICENSE` for details.

---

*Maintained by [Giniminds Solutions Pvt. Ltd.](https://www.giniminds.com) — Bangalore, India*
