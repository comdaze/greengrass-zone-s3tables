#!/usr/bin/env python3
"""
ControlAgent v1.1.0 — 控制下发组件（zone-aware）
GG_ZONE=gateway → 订阅 IoT Core 控制指令 → SSH 转发到一区
GG_ZONE=edge    → 不运行（idle）
"""
import json
import os
import subprocess
import time
import traceback

GG_ZONE = os.environ.get("GG_ZONE", "")
ZONE1_IP = os.environ.get("ZONE1_IP", "<ZONE1_PRIVATE_IP>")
SSH_KEY = "/home/ec2-user/.ssh/zone3_to_zone1"
SSH_USER = "ec2-user"
CONTROL_DIR = "/tmp/control-inbox"

LOG = "[ControlAgent v1.1.0]"


def on_control_message(topic, payload):
    try:
        cmd = json.loads(payload)
        command_id = cmd.get("command_id", "unknown")
        device_id = cmd.get("device_id", "unknown")
        action = cmd.get("action", "unknown")

        print(f"{LOG} Received: {command_id} -> {device_id} action={action}", flush=True)

        cmd_json = json.dumps(cmd, ensure_ascii=False)
        filename = f"cmd-{command_id}.json"
        ssh_cmd = [
            "sudo", "-u", "ec2-user",
            "ssh", "-i", SSH_KEY,
            "-o", "StrictHostKeyChecking=no",
            "-o", "ConnectTimeout=5",
            f"{SSH_USER}@{ZONE1_IP}",
            f"mkdir -p {CONTROL_DIR} && cat > {CONTROL_DIR}/{filename}"
        ]
        result = subprocess.run(
            ssh_cmd, input=cmd_json, capture_output=True, text=True, timeout=10
        )

        status = "forwarded" if result.returncode == 0 else "failed"
        error = result.stderr if result.returncode != 0 else None
        if error:
            print(f"{LOG} Forward failed: {error}", flush=True)
        else:
            print(f"{LOG} Forwarded: {command_id}", flush=True)

        report_control_status(command_id, status, error)

    except Exception as e:
        print(f"{LOG} Error: {e}", flush=True)
        traceback.print_exc()


def report_control_status(command_id, status, error=None):
    try:
        from awsiot.greengrasscoreipc import connect
        from awsiot.greengrasscoreipc.model import (
            PublishToIoTCoreRequest, QOS
        )
        payload = json.dumps({
            "command_id": command_id,
            "status": status,
            "error": error,
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        })
        ipc = connect()
        request = PublishToIoTCoreRequest(
            topic_name="windpower/control/status",
            qos=QOS.AT_LEAST_ONCE,
            payload=payload.encode("utf-8")
        )
        ipc.new_publish_to_iot_core().activate(request).result(timeout=5)
    except Exception as e:
        print(f"{LOG} Status report error: {e}", flush=True)


def main():
    print(f"{LOG} Started - zone={GG_ZONE}", flush=True)

    if GG_ZONE != "gateway":
        print(f"{LOG} Not gateway zone, idle", flush=True)
        while True:
            time.sleep(3600)

    from awsiot.greengrasscoreipc import connect
    from awsiot.greengrasscoreipc.model import (
        SubscribeToIoTCoreRequest, QOS, IoTCoreMessage
    )
    import awsiot.greengrasscoreipc.client as client

    print(f"{LOG} Gateway mode - subscribing to control topics", flush=True)
    ipc = connect()

    class ControlHandler(client.SubscribeToIoTCoreStreamHandler):
        def on_stream_event(self, event: IoTCoreMessage):
            topic = event.message.topic_name
            payload = event.message.payload.decode("utf-8")
            on_control_message(topic, payload)

        def on_stream_error(self, error):
            print(f"{LOG} Stream error: {error}", flush=True)
            return True

    for pattern in [
        "windpower/site/+/turbine/+/control",
        "windpower/site/+/ess/+/control",
        "windpower/site/+/grid/control",
    ]:
        request = SubscribeToIoTCoreRequest(
            topic_name=pattern, qos=QOS.AT_LEAST_ONCE
        )
        ipc.new_subscribe_to_iot_core(ControlHandler()).activate(request)
        print(f"{LOG} Subscribed: {pattern}", flush=True)

    while True:
        time.sleep(60)


if __name__ == "__main__":
    main()
