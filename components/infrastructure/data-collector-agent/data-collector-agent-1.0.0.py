#!/usr/bin/env python3
"""
DataCollectorAgent v1.0.0 — 三区数据上行组件
运行在 Zone3 联网 Greengrass Core 上
SSH 读取一区 /tmp/data-outbox/ 数据 → 预处理 → MQTT 发布到 IoT Core
"""
import json
import os
import subprocess
import time

# ─── 配置 ───
ZONE1_IP = os.environ.get("ZONE1_IP", "<ZONE1_PRIVATE_IP>")
SSH_KEY = "/home/ec2-user/.ssh/zone3_to_zone1"
SSH_USER = "ec2-user"
OUTBOX_DIR = "/tmp/data-outbox"
POLL_INTERVAL = 10

LOG = "[DataCollectorAgent v1.0.0]"


def ssh_cmd(remote_command, timeout=10):
    """执行 SSH 命令到一区"""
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
    """列出一区 outbox 中的 batch 文件"""
    result = ssh_cmd(f"ls {OUTBOX_DIR}/*.jsonl 2>/dev/null")
    if result.returncode != 0 or not result.stdout.strip():
        return []
    return result.stdout.strip().split("\n")


def ssh_read_file(filepath):
    """SSH 读取一区文件内容"""
    result = ssh_cmd(f"cat {filepath}", timeout=30)
    if result.returncode != 0:
        return None
    return result.stdout


def ssh_delete_file(filepath):
    """SSH 删除一区已读取的文件"""
    ssh_cmd(f"rm -f {filepath}")


def publish_mqtt(topic, payload):
    """通过 Greengrass IPC 发布 MQTT 消息到 IoT Core"""
    try:
        from awsiot.greengrasscoreipc import connect
        from awsiot.greengrasscoreipc.model import (
            PublishToIoTCoreRequest, QOS
        )
        ipc = connect()
        request = PublishToIoTCoreRequest(
            topic_name=topic,
            qos=QOS.AT_LEAST_ONCE,
            payload=payload.encode("utf-8")
        )
        ipc.new_publish_to_iot_core().activate(request).result(timeout=5)
        return True
    except Exception as e:
        print(f"{LOG} MQTT publish error: {e}", flush=True)
        return False


def determine_topic(record):
    """根据 device_type 确定 MQTT topic"""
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
    """处理一个 batch 文件"""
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
    print(f"{LOG} Started - polling Zone1 {ZONE1_IP}:{OUTBOX_DIR}", flush=True)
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
