#!/usr/bin/env python3
"""PingTest v1.0.0 — 端到端部署验证组件"""
import os, time, json
from datetime import datetime, timezone

GG_ZONE = os.environ.get("GG_ZONE", "")
LOG = "[PingTest v1.0.0]"

def main():
    print(f"{LOG} Started - zone={GG_ZONE}", flush=True)
    if GG_ZONE == "edge":
        # Zone1: 写一个标记文件证明部署成功
        marker = "/tmp/ping-test-alive.json"
        payload = {
            "component": "com.example.PingTest",
            "version": "1.0.0",
            "zone": GG_ZONE,
            "startTime": datetime.now(timezone.utc).isoformat(),
            "message": "Cloud-to-Zone1 deployment verified!"
        }
        with open(marker, "w") as f:
            json.dump(payload, f, indent=2)
        os.chmod(marker, 0o666)
        print(f"{LOG} Marker written: {marker}", flush=True)
        while True:
            print(f"{LOG} alive - {datetime.now(timezone.utc).isoformat()}", flush=True)
            time.sleep(60)
    else:
        print(f"{LOG} Not edge zone, idle", flush=True)
        while True:
            time.sleep(3600)

if __name__ == "__main__":
    main()
