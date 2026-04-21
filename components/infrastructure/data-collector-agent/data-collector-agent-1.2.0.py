#!/usr/bin/env python3
"""
DataCollectorAgent v1.2.0 — 数据上行组件（zone-aware）
GG_ZONE=gateway → SSH 读取一区 outbox → MQTT 发布到 IoT Core
GG_ZONE=edge    → 不运行（idle）

Fix: IPC 连接单例化，避免每条消息新建连接导致资源耗尽
"""
import json
import os
import subprocess
import time

GG_ZONE = os.environ.get("GG_ZONE", "")
ZONE1_IP = os.environ.get("ZONE1_IP", "<ZONE1_PRIVATE_IP>")
SSH_KEY = "/home/ec2-user/.ssh/zone3_to_zone1"
SSH_USER = "ec2-user"
OUTBOX_DIR = "/tmp/data-outbox"
POLL_INTERVAL = 10

LOG = "[DataCollectorAgent v1.2.0]"

# --- IPC singleton ---
_ipc_client = None


def get_ipc():
    global _ipc_client
    if _ipc_client is None:
        try:
            from awsiot.greengrasscoreipc import connect
            _ipc_client = connect()
            print(f"{LOG} IPC connected", flush=True)
        except Exception as e:
            print(f"{LOG} IPC connect failed: {e}", flush=True)
    return _ipc_client


def ssh_cmd(remote_command, timeout=10):
    cmd = [
        "sudo", "-u", "ec2-user",
        "ssh", "-i", SSH_KEY,
        "-o", "StrictHostKeyChecking=no",
        "-o", "ConnectTimeout=5",
        f"{SSH_USER}@{ZONE1_IP}",
        remote_command
    ]
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)


def ssh_list_outbox():
    result = ssh_cmd(f"ls {OUTBOX_DIR}/*.jsonl 2>/dev/null")
    if result.returncode != 0 or not result.stdout.strip():
        return []
    return result.stdout.strip().split("\n")


def ssh_read_file(filepath):
    result = ssh_cmd(f"cat {filepath}", timeout=30)
    if result.returncode != 0:
        return None
    return result.stdout


def ssh_delete_file(filepath):
    ssh_cmd(f"rm -f {filepath}")


def publish_mqtt(topic, payload):
    try:
        from awsiot.greengrasscoreipc.model import (
            PublishToIoTCoreRequest, QOS
        )
        ipc = get_ipc()
        if not ipc:
            return False
        request = PublishToIoTCoreRequest(
            topic_name=topic,
            qos=QOS.AT_LEAST_ONCE,
            payload=payload.encode("utf-8")
        )
        ipc.new_publish_to_iot_core().activate(request).result(timeout=5)
        return True
    except Exception as e:
        print(f"{LOG} MQTT publish error: {e}", flush=True)
        # Reset IPC client on error so next call reconnects
        global _ipc_client
        _ipc_client = None
        return False


def determine_topic(record):
    site_id = record.get("site_id", "unknown")
    device_id = record.get("device_id", "unknown")
    device_type = record.get("device_type", "unknown")
    topic_map = {
        "wind_turbine":   f"windpower/site/{site_id}/turbine/{device_id}/telemetry",
        "energy_storage": f"windpower/site/{site_id}/ess/{device_id}/telemetry",
        "grid_meter":     f"windpower/site/{site_id}/grid/telemetry",
    }
    return topic_map.get(device_type, f"windpower/site/{site_id}/unknown/telemetry")


def process_batch(content):
    published = 0
    for line in content.strip().split("\n"):
        if not line.strip():
            continue
        try:
            record = json.loads(line)
            topic = determine_topic(record)
            if publish_mqtt(topic, json.dumps(record, ensure_ascii=False)):
                published += 1
        except json.JSONDecodeError:
            print(f"{LOG} Invalid JSON: {line[:100]}", flush=True)
    return published


def main():
    print(f"{LOG} Started - zone={GG_ZONE}", flush=True)

    if GG_ZONE != "gateway":
        print(f"{LOG} Not gateway zone, idle", flush=True)
        while True:
            time.sleep(3600)

    print(f"{LOG} Gateway mode - polling Zone1 {ZONE1_IP}:{OUTBOX_DIR}", flush=True)
    while True:
        try:
            files = ssh_list_outbox()
            if files:
                print(f"{LOG} Found {len(files)} batch files", flush=True)
                for filepath in files:
                    content = ssh_read_file(filepath)
                    if content:
                        count = process_batch(content)
                        ssh_delete_file(filepath)
                        print(f"{LOG} Published {count} records from {os.path.basename(filepath)}", flush=True)
            time.sleep(POLL_INTERVAL)
        except Exception as e:
            print(f"{LOG} Error: {e}", flush=True)
            time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()
