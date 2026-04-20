#!/usr/bin/env python3

import os
import subprocess
import argparse
import shutil
import time

SERVICE_NAME = "mm2-migration"
MM2_CONFIG = "/tmp/mm2.properties"


# =========================
# Logging
# =========================
def log(msg):
    print(f"[INFO] {msg}")


# =========================
# Run Command (robust)
# =========================
def run(cmd):
    env = os.environ.copy()
    result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)

    if result.returncode != 0:
        print(result.stderr)
        raise Exception(f"Command failed: {cmd}")

    return result.stdout.strip()


# =========================
# Detect Kafka
# =========================
def detect_kafka():
    for var in ["KAFKA_HOME", "CONFLUENT_HOME"]:
        if os.environ.get(var):
            return os.environ[var]

    for path in ["/opt/kafka", "/opt/confluent/confluent-7.9.5"]:
        if os.path.exists(path):
            return path

    raise Exception("Kafka not found")


# =========================
# Get Topics
# =========================
def get_topics(kafka_bin, bootstrap):
    cmd = [f"{kafka_bin}/kafka-topics", "--bootstrap-server", bootstrap, "--list"]
    output = run(cmd)
    return [t for t in output.split("\n") if t and not t.startswith("__")]


# =========================
# Create MM2 Config (NO PREFIX)
# =========================
def create_mm2_config(osk, cp):
    config = f"""
clusters = osk, cp

osk.bootstrap.servers = {osk}
cp.bootstrap.servers = {cp}

osk->cp.enabled = true
osk->cp.topics = .*

tasks.max = 4

replication.policy.class=org.apache.kafka.connect.mirror.IdentityReplicationPolicy

sync.topic.configs.enabled=true
sync.group.offsets.enabled=true

emit.checkpoints.enabled=true
emit.heartbeats.enabled=true

checkpoints.topic.replication.factor=1
heartbeats.topic.replication.factor=1
offset-syncs.topic.replication.factor=1
"""
    with open(MM2_CONFIG, "w") as f:
        f.write(config)

    log(f"MM2 config created at {MM2_CONFIG}")


# =========================
# Create Systemd Service
# =========================
def create_service(kafka_home):
    service = f"""
[Unit]
Description=MM2 Migration Service
After=network.target

[Service]
Type=simple
ExecStart={kafka_home}/bin/connect-mirror-maker {MM2_CONFIG}
Restart=always
RestartSec=5
User=root

[Install]
WantedBy=multi-user.target
"""
    path = f"/etc/systemd/system/{SERVICE_NAME}.service"

    with open(path, "w") as f:
        f.write(service)

    run(["systemctl", "daemon-reexec"])
    run(["systemctl", "daemon-reload"])

    log("Systemd service created")


# =========================
# Start MM2
# =========================
def start_mm2():
    run(["systemctl", "enable", SERVICE_NAME])
    run(["systemctl", "restart", SERVICE_NAME])
    log("MM2 service started")


# =========================
# Wait for Replication (SMART)
# =========================
def wait_for_replication(kafka_bin, osk, cp, timeout=600):
    log("Waiting for topic replication (smart mode)...")

    start = time.time()

    while time.time() - start < timeout:
        osk_topics = set(get_topics(kafka_bin, osk))
        cp_topics = set(get_topics(kafka_bin, cp))

        # Remove internal topics
        osk_topics = {t for t in osk_topics if not t.startswith("mm2")}
        cp_topics = {t for t in cp_topics if not t.startswith("mm2")}

        if osk_topics.issubset(cp_topics):
            log("All topics replicated ✅")
            return True

        missing = osk_topics - cp_topics
        log(f"Still replicating... Missing: {missing}")

        time.sleep(10)

    raise Exception("Timeout: Replication not completed")


# =========================
# Verify Migration
# =========================
def verify(kafka_bin, osk, cp):
    osk_topics = set(get_topics(kafka_bin, osk))
    cp_topics = set(get_topics(kafka_bin, cp))

    osk_topics = {t for t in osk_topics if not t.startswith("mm2")}
    cp_topics = {t for t in cp_topics if not t.startswith("mm2")}

    missing = osk_topics - cp_topics

    if missing:
        raise Exception(f"Verification failed. Missing topics: {missing}")

    log("Verification successful ✅ All topics present")


# =========================
# MAIN
# =========================
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--osk-ip", required=True)
    parser.add_argument("--cp-ip", required=True)

    args = parser.parse_args()

    kafka_home = detect_kafka()
    kafka_bin = os.path.join(kafka_home, "bin")

    log("STEP 1: Pre-checks")
    get_topics(kafka_bin, f"{args.osk_ip}:9092")

    log("STEP 2: Create MM2 Config")
    create_mm2_config(f"{args.osk_ip}:9092", f"{args.cp_ip}:9092")

    log("STEP 3: Create Service")
    create_service(kafka_home)

    log("STEP 4: Start MM2")
    start_mm2()

    log("STEP 5: Wait for Replication")
    wait_for_replication(kafka_bin, f"{args.osk_ip}:9092", f"{args.cp_ip}:9092")

    log("STEP 6: Verify Migration")
    verify(kafka_bin, f"{args.osk_ip}:9092", f"{args.cp_ip}:9092")

    log("🎉 MIGRATION COMPLETED — MM2 STILL RUNNING (REAL-TIME SYNC ACTIVE)")


if __name__ == "__main__":
    main()

