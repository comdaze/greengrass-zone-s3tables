#!/usr/bin/env python3
"""
S3UploaderAgent v1.1.0 — 批量数据上传组件（zone-aware）
GG_ZONE=gateway → SSH 读取一区 outbox (JSONL) → 本地转 Parquet → 上传 S3
GG_ZONE=edge    → idle

与 DataCollectorAgent 并行运行：
- 本组件读取 outbox 文件但不删除（DataCollectorAgent 负责删除）
- 使用 marker 文件追踪已上传的文件，避免重复上传
- Zone3 (t3.large 8GB) 使用 pyarrow 将 JSONL 转为 Parquet 后上传

依赖: pip install pyarrow (Zone3 上安装)
"""
import json
import os
import subprocess
import time
from datetime import datetime, timezone
from collections import defaultdict
import pyarrow as pa
import pyarrow.parquet as pq

# ─── 配置 ───
GG_ZONE = os.environ.get("GG_ZONE", "")
ZONE1_IP = os.environ.get("ZONE1_IP", "<ZONE1_PRIVATE_IP>")
S3_BUCKET = os.environ.get("S3_BUCKET", "windpower-raw-data-<ACCOUNT_ID>")
SSH_KEY = "/home/ec2-user/.ssh/zone3_to_zone1"
SSH_USER = "ec2-user"
OUTBOX_DIR = "/tmp/data-outbox"
STAGE_DIR = "/tmp/s3-upload-stage"
MARKER_DIR = "/tmp/s3-upload-markers"
POLL_INTERVAL = 30
REGION = "cn-north-1"

LOG = "[S3UploaderAgent v1.1.0]"

# Parquet schema — 全 STRING 类型，与 Iceberg 表 schema 一致
PARQUET_SCHEMA = pa.schema([
    ("site_id", pa.string()),
    ("device_id", pa.string()),
    ("device_type", pa.string()),
    ("timestamp", pa.string()),
    ("location", pa.string()),
    ("measurements", pa.string()),
    ("status", pa.string()),
    ("alarm_code", pa.string()),
])

os.makedirs(STAGE_DIR, exist_ok=True)
os.makedirs(MARKER_DIR, exist_ok=True)


# ─── SSH helpers（复用 DataCollectorAgent 模式）───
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


# ─── Marker 去重（复用 Zone3TransferAgent 模式）───
def is_uploaded(filename):
    return os.path.exists(os.path.join(MARKER_DIR, os.path.basename(filename)))


def mark_uploaded(filename):
    open(os.path.join(MARKER_DIR, os.path.basename(filename)), "w").close()


def cleanup_old_markers(max_age_hours=48):
    now = time.time()
    for f in os.listdir(MARKER_DIR):
        path = os.path.join(MARKER_DIR, f)
        if now - os.path.getmtime(path) > max_age_hours * 3600:
            os.remove(path)


# ─── 分组、转 Parquet、上传 ───
def group_records(content):
    """解析 JSONL 内容，按 (device_type, date) 分组为 dict 列表"""
    groups = defaultdict(list)
    for line in content.strip().split("\n"):
        if not line.strip():
            continue
        try:
            record = json.loads(line)
            device_type = record.get("device_type", "unknown")
            ts = record.get("timestamp", "")
            date_str = ts[:10] if len(ts) >= 10 else datetime.now(timezone.utc).strftime("%Y-%m-%d")
            groups[(device_type, date_str)].append(record)
        except (json.JSONDecodeError, ValueError):
            print(f"{LOG} Invalid record: {line[:100]}", flush=True)
    return groups


def records_to_parquet(records, output_path):
    """将 dict 列表转为 Parquet 文件（全 STRING 列）"""
    arrays = {}
    for col in PARQUET_SCHEMA.names:
        arrays[col] = [str(r.get(col, "")) if r.get(col) is not None else "" for r in records]
    table = pa.table(arrays, schema=PARQUET_SCHEMA)
    pq.write_table(table, output_path)
    return len(records)


def upload_to_s3(local_path, s3_key):
    s3_uri = f"s3://{S3_BUCKET}/{s3_key}"
    cmd = ["aws", "s3", "cp", local_path, s3_uri, "--region", REGION, "--quiet"]
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
    if result.returncode == 0:
        print(f"{LOG} Uploaded: {s3_key}", flush=True)
        return True
    print(f"{LOG} Upload failed: {s3_key} - {result.stderr.strip()}", flush=True)
    return False


def process_file(filepath):
    """处理一个 outbox 文件：读取 JSONL → 分组 → 转 Parquet → 上传 S3"""
    content = ssh_read_file(filepath)
    if not content:
        return False

    groups = group_records(content)
    if not groups:
        return True

    batch_ts = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    all_ok = True

    for (device_type, date_str), records in groups.items():
        try:
            dt = datetime.strptime(date_str, "%Y-%m-%d")
            year, month, day = dt.year, f"{dt.month:02d}", f"{dt.day:02d}"
        except ValueError:
            year, month, day = "unknown", "00", "00"

        type_short = {"wind_turbine": "WT", "energy_storage": "ESS",
                       "grid_meter": "GRID"}.get(device_type, "UNK")

        # 写入 Parquet staging 文件
        stage_name = f"batch-{batch_ts}-{type_short}.parquet"
        stage_path = os.path.join(STAGE_DIR, stage_name)
        count = records_to_parquet(records, stage_path)

        # S3 key（Hive-style 分区）
        s3_key = (f"raw/device_type={device_type}"
                  f"/year={year}/month={month}/day={day}/{stage_name}")

        ok = upload_to_s3(stage_path, s3_key)
        if os.path.exists(stage_path):
            os.remove(stage_path)

        if ok:
            print(f"{LOG} {count} records → {s3_key}", flush=True)
        else:
            all_ok = False

    return all_ok


# ─── 主循环 ───
def main():
    print(f"{LOG} Started - zone={GG_ZONE}", flush=True)

    if GG_ZONE != "gateway":
        print(f"{LOG} Not gateway zone, idle", flush=True)
        while True:
            time.sleep(3600)

    print(f"{LOG} Gateway mode - polling Zone1 {ZONE1_IP}:{OUTBOX_DIR}", flush=True)
    print(f"{LOG} Uploading Parquet to s3://{S3_BUCKET}/raw/", flush=True)

    loop_count = 0
    while True:
        try:
            files = ssh_list_outbox()
            for filepath in files:
                filename = os.path.basename(filepath)
                if is_uploaded(filename):
                    continue

                print(f"{LOG} Processing: {filename}", flush=True)
                if process_file(filepath):
                    mark_uploaded(filename)
                    print(f"{LOG} Done: {filename}", flush=True)

            loop_count += 1
            if loop_count % 100 == 0:
                cleanup_old_markers()

            time.sleep(POLL_INTERVAL)

        except Exception as e:
            print(f"{LOG} Error: {e}", flush=True)
            time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()
