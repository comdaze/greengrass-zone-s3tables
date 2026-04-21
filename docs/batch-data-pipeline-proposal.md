# 新能源场站批量数据入湖方案

## 1. 背景与目标

### 1.1 现状

当前项目已实现两条数据管道：

1. **组件部署管道**（已完成）：Cloud → Zone3 → Zone1 组件自动部署与状态同步
2. **实时数据管道**（已完成）：Zone1 模拟数据 → Zone3 DataCollectorAgent → MQTT → IoT Core → Lambda (PyIceberg) → S3 Tables

实时管道端到端已验证，数据从边缘到 Athena 可查询。但存在以下特点：

| 维度 | 实时管道现状 |
|------|-------------|
| 架构 | 逐条消息：IoT Rule → Lambda → PyIceberg append |
| 延迟 | 秒级 |
| 成本 | ~485 RMB/月（Lambda 50M 调用为主） |
| 适用场景 | 实时告警、低延迟监控 |

### 1.2 目标

新增一条**批量数据入湖管道**，作为低成本的分析数据通道：

```
Zone1 outbox (JSONL)
    ──SSH──→ Zone3 S3UploaderAgent（新组件）
    ──本地转 Parquet──→ 暂存 /tmp/s3-stage/
    ──aws s3 cp──→ S3 原始数据桶（Parquet, Hive-style 分区）
    ──S3 Event → EventBridge → Lambda（攒批触发）──→ Glue Batch ETL
    → S3 Tables（Iceberg 格式）
    → Athena 查询
```

### 1.3 与现有管道的关系

```
现有实时管道（保持不变）                  本方案（新增）
┌─────────────────────────────┐       ┌──────────────────────────────────┐
│ Zone1 → Zone3               │       │ Zone1 → Zone3                    │
│ DataCollectorAgent           │       │ S3UploaderAgent（新组件）         │
│    ↓ MQTT                   │       │    ↓ aws s3 cp                   │
│ IoT Core → Lambda (PyIceberg)│       │ S3 原始数据桶 (Parquet)           │
│    ↓                        │       │    ↓ S3 Event → Lambda 攒批触发   │
│ S3 Tables (Iceberg)         │       │ Glue Batch ETL                   │
│    ↓                        │       │    ↓                             │
│ 实时告警 / 低延迟监控        │       │ S3 Tables (Iceberg) → 批量分析    │
└─────────────────────────────┘       └──────────────────────────────────┘
              │                                       │
              └─── 各自写入独立 S3 Tables 桶 ───┘
                    (windpower-data)          (windpower-batch-data)
```

**共存原则**：
- 两条管道**并行运行**，互不影响
- S3UploaderAgent 读取 outbox 但**不删除文件**（DataCollectorAgent 负责删除）
- 批量管道写入**独立的** S3 Tables 桶 `windpower-batch-data`（与实时管道的 `windpower-data` 隔离）
- 实时管道保留用于告警和低延迟监控，批量管道用于分析入湖

### 1.4 成本对比概览

| 维度 | 实时管道 | 批量管道 |
|------|---------|---------|
| 数据入湖延迟 | 秒级 | ~5 分钟（攒批窗口） |
| 月度成本（估） | ~485 RMB | ~190 RMB |
| 适用场景 | 实时告警/监控 | 历史分析/报表 |

---

## 2. 架构设计

### 2.1 整体架构

```
┌──────────────────────────────────────────────────────────────────────────┐
│                          AWS Cloud (cn-north-1)                          │
│                                                                          │
│  ┌──────────────────────┐                                                │
│  │  S3 原始数据桶        │   S3 Event                                    │
│  │  windpower-raw-data   │─→EventBridge─→┌────────────────┐             │
│  │  (Parquet, Hive 分区) │              │ Lambda 攒批触发  │             │
│  └──────────────────────┘              │ (5min cooldown) │             │
│                                         └───────┬────────┘             │
│                                                  ↓                      │
│                                         ┌──────────────┐               │
│                                         │  Glue ETL    │               │
│                                         │  Batch Job   │               │
│                                         │  PySpark     │               │
│                                         └──────┬───────┘               │
│                                                │                        │
│  ┌──────────────┐   ┌──────────────┐   ┌───────────────↓────────────┐  │
│  │  S3 Tables   │   │   Athena     │   │   Glue Data Catalog        │  │
│  │  (Iceberg)   │←──│  SQL 查询    │   │   s3tablescatalog          │  │
│  │  windpower-  │   │  历史分析    │   │   (Federated Catalog)      │  │
│  │  data        │   └──────────────┘   └────────────────────────────┘  │
│  └──────────────┘                                                        │
│                                                                          │
└───────┬──────────────────────────────────────────────────────────────────┘
        │ TLS/HTTPS (S3 API)
┌───────┼──────────────────────────────────────────────────────────────────┐
│  三区（Zone 3）联网边缘网关                                               │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Greengrass Nucleus                                                │  │
│  │  ├── S3UploaderAgent（新增：批量上传）                              │  │
│  │  │   ├── SSH 读取一区 outbox (JSONL)                               │  │
│  │  │   ├── 按 device_type + 日期 分组 → 本地转 Parquet              │  │
│  │  │   └── aws s3 cp Parquet 上传到 S3 原始数据桶                   │  │
│  │  ├── DataCollectorAgent（已有：实时 MQTT 上传，保持不变）           │  │
│  │  ├── Zone3TransferAgent（已有：组件传输 + 库存同步）               │  │
│  │  └── 其他组件                                                      │  │
│  └────────────────────────────────────────────────────────────────────┘  │
└───────┼──────────────────────────────────────────────────────────────────┘
        │ SSH
┌───────┼──────────────────────────────────────────────────────────────────┐
│  一区（Zone 1）离线边缘网关                                               │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Greengrass Nucleus (离线)                                         │  │
│  │  ├── WindpowerSimulator（数据模拟 → /tmp/data-outbox/*.jsonl）     │  │
│  │  └── 其他组件                                                      │  │
│  └────────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────┘
```

### 2.2 数据流路径

```
Zone1 WindpowerSimulator → /tmp/data-outbox/batch-{ts}.jsonl
    ──SSH cat──→ Zone3 S3UploaderAgent
    → 按 device_type + date 分组
    → 本地 pyarrow 转 Parquet，暂存 /tmp/s3-stage/
    ──aws s3 cp──→ s3://windpower-raw-data-456370280007/raw/
                   device_type=wind_turbine/year=2026/month=04/day=21/batch-{ts}.parquet
                   device_type=energy_storage/year=2026/month=04/day=21/batch-{ts}.parquet
                   device_type=grid_meter/year=2026/month=04/day=21/batch-{ts}.parquet
    ──S3 Event → EventBridge → Lambda（5min cooldown）──→ Glue ETL Job
    → DynamicFrame(format="parquet") → filter by device_type → append to Iceberg
    → S3 Tables: turbine_telemetry / ess_telemetry / grid_telemetry
```

---

## 3. S3 原始数据桶设计

### 3.1 创建存储桶

```bash
aws s3 mb s3://windpower-raw-data-456370280007 --region cn-north-1

# 启用 EventBridge 通知（供将来扩展用）
aws s3api put-bucket-notification-configuration \
  --bucket windpower-raw-data-456370280007 \
  --notification-configuration '{"EventBridgeConfiguration": {}}'
```

### 3.2 Hive-style 分区结构

```
s3://windpower-raw-data-456370280007/
└── raw/
    ├── device_type=wind_turbine/
    │   ├── year=2026/
    │   │   ├── month=04/
    │   │   │   ├── day=21/
    │   │   │   │   ├── batch-20260421153045-WT.parquet
    │   │   │   │   └── batch-20260421153115-WT.parquet
    │   │   │   └── day=22/
    │   │   │       └── ...
    │   │   └── month=05/
    │   │       └── ...
    │   └── ...
    ├── device_type=energy_storage/
    │   └── year=2026/month=04/day=21/
    │       └── batch-20260421153045-ESS.parquet
    └── device_type=grid_meter/
        └── year=2026/month=04/day=21/
            └── batch-20260421153045-GRID.parquet
```

每个 Parquet 文件包含同一 `device_type` 同一天的记录，schema 全部为 STRING 类型：

| 列 | 类型 | 说明 |
|---|------|------|
| site_id | STRING | 场站 ID |
| device_id | STRING | 设备 ID |
| device_type | STRING | 设备类型 |
| timestamp | STRING | ISO 8601 UTC |
| location | STRING | JSON 字符串（lat/lon） |
| measurements | STRING | JSON 字符串（遥测数据） |
| status | STRING | 设备状态 |
| alarm_code | STRING | 告警代码 |

> **格式选型**：Zone1→Zone3 传输 JSONL 原始格式，Zone3 S3UploaderAgent 使用 pyarrow 本地转 Parquet 后上传。
> Zone3 为 t3.large (8GB)，pyarrow 运行无压力。Parquet 相比 JSONL 压缩率更高、Glue 读取更快。

### 3.3 生命周期规则

```bash
# 原始 Parquet 保留 30 天后自动删除（Glue 已写入 Iceberg，原始数据可清理）
aws s3api put-bucket-lifecycle-configuration \
  --bucket windpower-raw-data-456370280007 \
  --lifecycle-configuration '{
    "Rules": [{
      "ID": "expire-raw-data-30d",
      "Status": "Enabled",
      "Filter": {"Prefix": "raw/"},
      "Expiration": {"Days": 30}
    }]
  }'
```

---

## 4. S3UploaderAgent 组件

### 4.1 设计要点

- **Zone-aware**：仅在 `GG_ZONE=gateway`（Zone3）上运行
- **SSH 读取**：复用 DataCollectorAgent 的 SSH helpers 模式，从 Zone1 读取 JSONL 原始数据
- **JSONL → Parquet 转换**：Zone3 (t3.large 8GB) 使用 pyarrow 将 JSONL 转为 Parquet 后上传
- **不删除 outbox 文件**：由 DataCollectorAgent 负责删除，避免冲突
- **Marker 去重**：复用 Zone3TransferAgent 的 MARKER_DIR 模式，已上传的文件不重复处理
- **Staging**：先写本地 Parquet 到 /tmp/s3-upload-stage/，再上传 S3
- **S3 上传**：通过 `aws s3 cp` 命令，Greengrass TES 提供临时凭证
- **QuestDB 写入**（可选）：同时将数据写入 Zone3 本地 QuestDB 供时序查询

### 4.2 代码：s3-uploader-agent-1.0.0.py

```python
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
ZONE1_IP = os.environ.get("ZONE1_IP", "10.0.2.40")
S3_BUCKET = os.environ.get("S3_BUCKET", "windpower-raw-data-456370280007")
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
```

### 4.3 Recipe

```yaml
RecipeFormatVersion: '2020-01-25'
ComponentName: com.example.S3UploaderAgent
ComponentVersion: '1.0.0'
ComponentDescription: '批量数据上传 - SSH读取一区outbox → S3 Hive分区上传'
ComponentPublisher: System
ComponentConfiguration:
  DefaultConfiguration:
    ggZone: "gateway"
    zone1Ip: "10.0.2.40"
    s3Bucket: "windpower-raw-data-456370280007"
Manifests:
  - Platform:
      os: linux
    Lifecycle:
      Setenv:
        GG_ZONE: "{configuration:/ggZone}"
        ZONE1_IP: "{configuration:/zone1Ip}"
        S3_BUCKET: "{configuration:/s3Bucket}"
      Run: python3 -u {artifacts:path}/s3-uploader-agent-1.0.0.py
```

> **注意**：此组件不需要 IPC/MQTT 权限（不发布 MQTT 消息）。S3 上传通过 Greengrass Token Exchange Service (TES) 角色获取临时凭证，需要在 TES 角色上添加 S3 PutObject 权限（见第 6 节）。

---

## 5. Glue Batch ETL 作业

### 5.1 设计要点

- **Glue 5.0**（必须，4.0 不支持 S3 Tables）：原生支持 Apache Iceberg + S3 Tables REST catalog
- **PySpark**：DynamicFrame 读取 Parquet → 按 `device_type` 分流 → `writeTo().append()` 到 Iceberg 表
- **Job Bookmark**：Glue 自动追踪已处理的 S3 文件，避免重复写入
- **S3 事件触发**：S3 PutObject → EventBridge → Lambda（攒批 cooldown）→ Glue Job
- **最小资源**：2x G.1X workers（~160 MB/天数据量不需要更多）

### 5.2 Glue ETL 脚本（已验证）

> **重要**：必须使用 **Glue 5.0** + **REST catalog** 方式访问 S3 Tables。详见 [踩坑记录](#113-踩坑记录)。

```python
"""
Glue Batch ETL: S3 Parquet (Hive 分区) → S3 Tables (Iceberg)
触发方式: S3 Event → EventBridge → Lambda (攒批 cooldown 5min) → Glue Job
输入: s3://windpower-raw-data-456370280007/raw/ (Parquet, 全 STRING 列)
输出: S3 Tables windpower-batch-data / telemetry / {turbine|ess|grid}_telemetry

关键配置:
- Glue 5.0 (不是 4.0)
- REST catalog (不是 GlueCatalog + glue.id)
- S3 Tables catalog 通过 --conf 参数配置, 脚本中直接使用 s3tables.database.table
"""
import sys
from pyspark.context import SparkContext
from pyspark.sql.functions import col
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "S3_RAW_PATH",
    "ICEBERG_DATABASE",
])

# 使用 Glue 管理的 SparkContext (catalog 通过 --conf Job 参数配置)
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

S3_RAW_PATH = args["S3_RAW_PATH"]
DATABASE = args["ICEBERG_DATABASE"]
CATALOG_NAME = "s3tables"  # 对应 --conf 中配置的 spark.sql.catalog.s3tables

# 设备类型 → Iceberg 表名映射
TABLE_MAP = {
    "wind_turbine": "turbine_telemetry",
    "energy_storage": "ess_telemetry",
    "grid_meter": "grid_telemetry",
}

# 使用 Glue DynamicFrame 读取新 Parquet 文件（支持 Job Bookmark）
dynamic_frame = glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    format="parquet",
    connection_options={
        "paths": [S3_RAW_PATH],
        "recurse": True,
    },
    transformation_ctx="raw_input",
)

df = dynamic_frame.toDF()

if df.count() == 0:
    print("No new data to process, exiting.")
    job.commit()
    sys.exit(0)

print(f"Processing {df.count()} records")
df.printSchema()

# 确保表存在（首次运行时自动创建带 schema 的 Iceberg 表）
CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS {catalog}.{db}.{table} (
    site_id STRING,
    device_id STRING,
    device_type STRING,
    timestamp STRING,
    location STRING,
    measurements STRING,
    status STRING,
    alarm_code STRING
) USING iceberg
"""

for table_name in TABLE_MAP.values():
    try:
        spark.sql(CREATE_TABLE_SQL.format(
            catalog=CATALOG_NAME, db=DATABASE, table=table_name))
    except Exception as e:
        print(f"CREATE TABLE {table_name} note: {e}")

# 按 device_type 分流写入对应 Iceberg 表
# Parquet 已是全 STRING 列，无需 to_json() 转换
for device_type, table_name in TABLE_MAP.items():
    filtered = df.filter(col("device_type") == device_type)
    count = filtered.count()
    if count == 0:
        continue

    output = filtered.select(
        "site_id", "device_id", "device_type", "timestamp",
        "location", "measurements", "status", "alarm_code"
    )

    iceberg_table = f"{CATALOG_NAME}.{DATABASE}.{table_name}"
    print(f"Writing {count} records to {iceberg_table}")
    output.writeTo(iceberg_table).append()
    print(f"Successfully wrote {count} records to {iceberg_table}")

print("ETL complete")
job.commit()
```

### 5.3 上传 ETL 脚本到 S3

> **注意**：S3 脚本路径和 Glue Job 名称沿用 `jsonl` 命名（历史原因），实际脚本已改为读取 Parquet 格式。本地文件已重命名为 `etl_parquet_to_iceberg.py`。

```bash
aws s3 cp glue/batch-etl/etl_parquet_to_iceberg.py \
  s3://iec104-greengrass-components-1769048317/glue-scripts/etl_jsonl_to_iceberg.py \
  --region cn-north-1
```

### 5.4 创建 Glue Job（已验证配置）

> **关键**: 必须使用 `--glue-version "5.0"` 和 REST catalog `--conf` 参数。

```bash
aws glue create-job --region cn-north-1 \
  --name batch-etl-jsonl-to-iceberg \
  --role arn:aws-cn:iam::456370280007:role/role_glue_batch_etl \
  --command '{
    "Name": "glueetl",
    "ScriptLocation": "s3://iec104-greengrass-components-1769048317/glue-scripts/etl_jsonl_to_iceberg.py",
    "PythonVersion": "3"
  }' \
  --glue-version "5.0" \
  --number-of-workers 2 \
  --worker-type "G.1X" \
  --default-arguments '{
    "--S3_RAW_PATH": "s3://windpower-raw-data-456370280007/raw/",
    "--ICEBERG_DATABASE": "telemetry",
    "--job-bookmark-option": "job-bookmark-enable",
    "--enable-metrics": "true",
    "--TempDir": "s3://iec104-greengrass-components-1769048317/glue-temp/",
    "--conf": "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions --conf spark.sql.catalog.s3tables=org.apache.iceberg.spark.SparkCatalog --conf spark.sql.catalog.s3tables.type=rest --conf spark.sql.catalog.s3tables.uri=https://s3tables.cn-north-1.amazonaws.com.cn/iceberg --conf spark.sql.catalog.s3tables.warehouse=arn:aws-cn:s3tables:cn-north-1:456370280007:bucket/windpower-batch-data --conf spark.sql.catalog.s3tables.rest.sigv4-enabled=true --conf spark.sql.catalog.s3tables.rest.signing-name=s3tables --conf spark.sql.catalog.s3tables.rest.signing-region=cn-north-1 --conf spark.sql.catalog.s3tables.io-impl=org.apache.iceberg.aws.s3.S3FileIO --conf spark.sql.catalog.s3tables.rest-metrics-reporting-enabled=false --conf spark.sql.defaultCatalog=s3tables"
  }'
```

### 5.5 手动测试

```bash
# 手动启动一次 ETL Job 验证
aws glue start-job-run --region cn-north-1 \
  --job-name batch-etl-jsonl-to-iceberg

# 查看运行状态
aws glue get-job-runs --region cn-north-1 \
  --job-name batch-etl-jsonl-to-iceberg \
  --max-items 1
```

---

## 6. IAM 角色与权限

### 6.1 更新 Greengrass TES 角色（S3 上传权限）

S3UploaderAgent 通过 Greengrass Token Exchange Service 获取临时凭证，需要在 TES 角色上添加 S3 PutObject 权限。

```bash
# 查看当前 TES 角色名
aws greengrassv2 get-service-role-for-account --region cn-north-1 2>/dev/null || \
  echo "Check Greengrass Core device config for TES role"

# 添加 S3 上传策略
aws iam put-role-policy \
  --role-name GreengrassV2TokenExchangeRole \
  --policy-name S3UploaderPolicy \
  --policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:GetBucketLocation"],
      "Resource": [
        "arn:aws-cn:s3:::windpower-raw-data-456370280007",
        "arn:aws-cn:s3:::windpower-raw-data-456370280007/*"
      ]
    }]
  }'
```

### 6.2 创建 Glue ETL 角色

```bash
aws iam create-role --region cn-north-1 \
  --role-name role_glue_batch_etl \
  --assume-role-policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Principal": {"Service": "glue.amazonaws.com"},
      "Action": "sts:AssumeRole"
    }]
  }'

aws iam put-role-policy \
  --role-name role_glue_batch_etl \
  --policy-name GlueBatchETLPolicy \
  --policy-document '{
    "Version": "2012-10-17",
    "Statement": [
      {
        "Sid": "S3RawBucketRead",
        "Effect": "Allow",
        "Action": ["s3:GetObject", "s3:ListBucket"],
        "Resource": [
          "arn:aws-cn:s3:::windpower-raw-data-456370280007",
          "arn:aws-cn:s3:::windpower-raw-data-456370280007/*"
        ]
      },
      {
        "Sid": "S3TempBucket",
        "Effect": "Allow",
        "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject",
                   "s3:ListBucket"],
        "Resource": [
          "arn:aws-cn:s3:::iec104-greengrass-components-1769048317",
          "arn:aws-cn:s3:::iec104-greengrass-components-1769048317/glue-temp/*",
          "arn:aws-cn:s3:::iec104-greengrass-components-1769048317/glue-scripts/*"
        ]
      },
      {
        "Sid": "S3TablesAccess",
        "Effect": "Allow",
        "Action": ["s3tables:*"],
        "Resource": "*"
      },
      {
        "Sid": "S3DataAccess",
        "Effect": "Allow",
        "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject",
                   "s3:ListBucket", "s3:GetBucketLocation",
                   "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"],
        "Resource": "*"
      },
      {
        "Sid": "GlueCatalog",
        "Effect": "Allow",
        "Action": ["glue:*"],
        "Resource": [
          "arn:aws-cn:glue:cn-north-1:456370280007:catalog",
          "arn:aws-cn:glue:cn-north-1:456370280007:catalog/s3tablescatalog/*",
          "arn:aws-cn:glue:cn-north-1:456370280007:catalog/s3tablescatalog",
          "arn:aws-cn:glue:cn-north-1:456370280007:database/*",
          "arn:aws-cn:glue:cn-north-1:456370280007:table/*/*"
        ]
      },
      {
        "Sid": "LakeFormation",
        "Effect": "Allow",
        "Action": ["lakeformation:GetDataAccess"],
        "Resource": "*"
      },
      {
        "Sid": "CloudWatchLogs",
        "Effect": "Allow",
        "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
        "Resource": "arn:aws-cn:logs:cn-north-1:456370280007:*"
      }
    ]
  }'
```

### 6.3 授权 Glue 角色访问 S3 Tables（Lake Formation）

```bash
# 授权数据库
aws lakeformation grant-permissions --region cn-north-1 \
  --principal DataLakePrincipalIdentifier=arn:aws-cn:iam::456370280007:role/role_glue_batch_etl \
  --permissions ALL \
  --resource '{
    "Database": {
      "CatalogId": "456370280007:s3tablescatalog/windpower-batch-data",
      "Name": "telemetry"
    }
  }'

# 授权各表
for TABLE in turbine_telemetry ess_telemetry grid_telemetry; do
  aws lakeformation grant-permissions --region cn-north-1 \
    --principal DataLakePrincipalIdentifier=arn:aws-cn:iam::456370280007:role/role_glue_batch_etl \
    --permissions ALL \
    --resource "{
      \"Table\": {
        \"CatalogId\": \"456370280007:s3tablescatalog/windpower-batch-data\",
        \"DatabaseName\": \"telemetry\",
        \"Name\": \"${TABLE}\"
      }
    }"
done
```

### 6.4 创建 EventBridge → Glue 触发角色

```bash
aws iam create-role --region cn-north-1 \
  --role-name role_eventbridge_glue_trigger \
  --assume-role-policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Principal": {"Service": "events.amazonaws.com"},
      "Action": "sts:AssumeRole"
    }]
  }'

aws iam put-role-policy \
  --role-name role_eventbridge_glue_trigger \
  --policy-name GlueTriggerPolicy \
  --policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Action": ["glue:notifyEvent"],
      "Resource": "*"
    }]
  }'
```

---

## 7. S3 事件触发（攒批模式）

### 7.1 触发机制设计

```
S3 PutObject (raw/*.parquet)
    → EventBridge Rule（匹配 s3:ObjectCreated）
    → Lambda（glue-batch-etl-trigger）
        ├── 检查 Glue Job 是否正在运行
        ├── 检查距上次启动是否超过 COOLDOWN（5 分钟）
        ├── 未满足 → 跳过（等待下一个 S3 事件再检查）
        └── 满足 → 启动 Glue Job（Job Bookmark 自动处理增量文件）
```

**攒批原理**：
- S3UploaderAgent 每 30 秒上传一批文件，每次上传都会触发 Lambda
- Lambda 通过 **cooldown 机制**（默认 5 分钟）避免频繁启动 Glue Job
- cooldown 期间积累的文件由下一次 Glue Job 通过 Job Bookmark 批量处理
- 效果：~5 分钟攒批窗口，Glue Job 每次处理 ~10 批数据

### 7.2 前置条件：S3 桶启用 EventBridge 通知

```bash
# 3.1 节已配置，确认即可
aws s3api get-bucket-notification-configuration \
  --bucket windpower-raw-data-456370280007 \
  --region cn-north-1
# 应包含 "EventBridgeConfiguration": {}
```

### 7.3 Lambda 攒批触发器

```python
# lambda/glue-batch-trigger/index.py
import boto3
import time
import os

glue = boto3.client("glue")

JOB_NAME = os.environ.get("GLUE_JOB_NAME", "batch-etl-jsonl-to-iceberg")
COOLDOWN_SECONDS = int(os.environ.get("COOLDOWN_SECONDS", "300"))  # 5 分钟


def lambda_handler(event, context):
    """S3 事件触发，攒批启动 Glue ETL Job。

    攒批逻辑：
    1. 如果 Glue Job 正在运行 → 跳过（运行中的 Job 会处理已有文件）
    2. 如果上次 Job 启动时间 < COOLDOWN → 跳过（等攒批窗口结束）
    3. 否则 → 启动新的 Glue Job Run
    """
    # 检查最近的 Job Run 状态
    try:
        runs = glue.get_job_runs(JobName=JOB_NAME, MaxResults=1)
        if runs["JobRuns"]:
            latest = runs["JobRuns"][0]
            status = latest["JobRunState"]

            # Job 正在运行，跳过
            if status in ("STARTING", "RUNNING", "STOPPING"):
                print(f"Job {JOB_NAME} is {status}, skipping")
                return {"triggered": False, "reason": f"job_{status.lower()}"}

            # Cooldown 检查：上次启动时间距今是否超过阈值
            started = latest["StartedOn"].timestamp()
            elapsed = time.time() - started
            if elapsed < COOLDOWN_SECONDS:
                remaining = int(COOLDOWN_SECONDS - elapsed)
                print(f"Cooldown: {remaining}s remaining, skipping")
                return {"triggered": False, "reason": "cooldown", "remaining_seconds": remaining}
    except Exception as e:
        print(f"Error checking job runs: {e}")
        # 查询失败时仍尝试启动

    # 启动 Glue Job
    try:
        response = glue.start_job_run(JobName=JOB_NAME)
        run_id = response["JobRunId"]
        print(f"Started {JOB_NAME}: {run_id}")
        return {"triggered": True, "jobRunId": run_id}
    except glue.exceptions.ConcurrentRunsExceededException:
        print(f"Concurrent run limit reached, skipping")
        return {"triggered": False, "reason": "concurrent_limit"}
    except Exception as e:
        print(f"Failed to start job: {e}")
        raise
```

### 7.4 部署 Lambda

```bash
# 创建部署包
mkdir -p /tmp/glue-batch-trigger
cat > /tmp/glue-batch-trigger/index.py << 'PYEOF'
import boto3, time, os

glue = boto3.client("glue")
JOB_NAME = os.environ.get("GLUE_JOB_NAME", "batch-etl-jsonl-to-iceberg")
COOLDOWN_SECONDS = int(os.environ.get("COOLDOWN_SECONDS", "300"))

def lambda_handler(event, context):
    try:
        runs = glue.get_job_runs(JobName=JOB_NAME, MaxResults=1)
        if runs["JobRuns"]:
            latest = runs["JobRuns"][0]
            status = latest["JobRunState"]
            if status in ("STARTING", "RUNNING", "STOPPING"):
                print(f"Job is {status}, skipping")
                return {"triggered": False, "reason": f"job_{status.lower()}"}
            elapsed = time.time() - latest["StartedOn"].timestamp()
            if elapsed < COOLDOWN_SECONDS:
                print(f"Cooldown: {int(COOLDOWN_SECONDS - elapsed)}s remaining")
                return {"triggered": False, "reason": "cooldown"}
    except Exception as e:
        print(f"Check failed: {e}")
    try:
        resp = glue.start_job_run(JobName=JOB_NAME)
        print(f"Started: {resp['JobRunId']}")
        return {"triggered": True, "jobRunId": resp["JobRunId"]}
    except glue.exceptions.ConcurrentRunsExceededException:
        return {"triggered": False, "reason": "concurrent_limit"}
PYEOF

cd /tmp/glue-batch-trigger && zip -j /tmp/glue-batch-trigger.zip index.py

# 创建 Lambda 函数
aws lambda create-function --region cn-north-1 \
  --function-name glue-batch-etl-trigger \
  --runtime python3.12 \
  --handler index.lambda_handler \
  --role arn:aws-cn:iam::456370280007:role/role_lambda_glue_trigger \
  --zip-file fileb:///tmp/glue-batch-trigger.zip \
  --timeout 30 --memory-size 128 \
  --environment 'Variables={GLUE_JOB_NAME=batch-etl-jsonl-to-iceberg,COOLDOWN_SECONDS=300}'
```

### 7.5 创建 EventBridge 规则

```bash
# 创建规则：匹配 S3 PutObject 事件
aws events put-rule --region cn-north-1 \
  --name rule_s3_raw_to_glue_etl \
  --state ENABLED \
  --description "S3 raw Parquet upload triggers Glue ETL (with cooldown)" \
  --event-pattern '{
    "source": ["aws.s3"],
    "detail-type": ["Object Created"],
    "detail": {
      "bucket": {"name": ["windpower-raw-data-456370280007"]},
      "object": {"key": [{"prefix": "raw/"}]}
    }
  }'

# 添加 Lambda 作为目标
aws events put-targets --region cn-north-1 \
  --rule rule_s3_raw_to_glue_etl \
  --targets '[{
    "Id": "glue-batch-trigger",
    "Arn": "arn:aws-cn:lambda:cn-north-1:456370280007:function:glue-batch-etl-trigger"
  }]'

# 授权 EventBridge 调用 Lambda
aws lambda add-permission --region cn-north-1 \
  --function-name glue-batch-etl-trigger \
  --statement-id eventbridge-s3-trigger \
  --action lambda:InvokeFunction \
  --principal events.amazonaws.com \
  --source-arn arn:aws-cn:events:cn-north-1:456370280007:rule/rule_s3_raw_to_glue_etl
```

### 7.6 Lambda IAM 角色

```bash
# 创建角色（如果尚未创建）
aws iam create-role --region cn-north-1 \
  --role-name role_lambda_glue_trigger \
  --assume-role-policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Principal": {"Service": "lambda.amazonaws.com"},
      "Action": "sts:AssumeRole"
    }]
  }'

# 附加权限：CloudWatch Logs + Glue Job 操作
aws iam put-role-policy --region cn-north-1 \
  --role-name role_lambda_glue_trigger \
  --policy-name glue-trigger-policy \
  --policy-document '{
    "Version": "2012-10-17",
    "Statement": [
      {
        "Effect": "Allow",
        "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
        "Resource": "arn:aws-cn:logs:cn-north-1:456370280007:*"
      },
      {
        "Effect": "Allow",
        "Action": ["glue:StartJobRun", "glue:GetJobRuns"],
        "Resource": "arn:aws-cn:glue:cn-north-1:456370280007:job/batch-etl-jsonl-to-iceberg"
      }
    ]
  }'
```

### 7.7 调整攒批窗口

通过环境变量 `COOLDOWN_SECONDS` 控制攒批时间：

```bash
# 改为 10 分钟攒批窗口
aws lambda update-function-configuration --region cn-north-1 \
  --function-name glue-batch-etl-trigger \
  --environment 'Variables={GLUE_JOB_NAME=batch-etl-jsonl-to-iceberg,COOLDOWN_SECONDS=600}'

# 改为 2 分钟（更实时，但 Glue 成本更高）
aws lambda update-function-configuration --region cn-north-1 \
  --function-name glue-batch-etl-trigger \
  --environment 'Variables={GLUE_JOB_NAME=batch-etl-jsonl-to-iceberg,COOLDOWN_SECONDS=120}'
```

---

## 8. 数据验证

### 8.1 验证 S3 原始数据

```bash
# 检查数据是否已上传到 S3
aws s3 ls s3://windpower-raw-data-456370280007/raw/ --recursive --region cn-north-1 | head -20

# 查看某天的数据
aws s3 ls s3://windpower-raw-data-456370280007/raw/device_type=wind_turbine/year=2026/month=04/day=21/

# 下载一个文件检查内容
aws s3 cp s3://windpower-raw-data-456370280007/raw/device_type=wind_turbine/year=2026/month=04/day=21/batch-20260421153045-WT.parquet /tmp/check.parquet
python3 -c "import pyarrow.parquet as pq; t=pq.read_table('/tmp/check.parquet'); print(t.to_pandas().head())"
```

### 8.2 验证 Glue ETL 结果

```bash
# 查看 Glue Job 运行历史
aws glue get-job-runs --region cn-north-1 \
  --job-name batch-etl-jsonl-to-iceberg \
  --max-items 5

# 查看 Job Bookmark 状态
aws glue get-job-bookmark --region cn-north-1 \
  --job-name batch-etl-jsonl-to-iceberg
```

### 8.3 Athena 查询验证

```sql
-- 验证批量管道写入的数据
SELECT COUNT(*) AS total,
       MIN(timestamp) AS earliest,
       MAX(timestamp) AS latest
FROM "s3tablescatalog/windpower-batch-data"."telemetry"."turbine_telemetry";

-- 按小时统计数据量（验证批量写入节奏）
SELECT DATE_TRUNC('hour', CAST(timestamp AS TIMESTAMP)) AS hour,
       COUNT(*) AS records
FROM "s3tablescatalog/windpower-batch-data"."telemetry"."turbine_telemetry"
WHERE timestamp > DATE_ADD('day', -1, NOW())
GROUP BY 1
ORDER BY 1 DESC;
```

### 8.4 端到端测试步骤

1. 确认 Zone1 WindpowerSimulator 正在生成数据到 `/tmp/data-outbox/`
2. 确认 Zone3 S3UploaderAgent 日志显示上传成功
3. 检查 S3 原始数据桶有新文件（Hive 分区结构正确）
4. S3 上传事件自动触发 Glue ETL Job（或手动 `aws glue start-job-run`）
5. Glue Job 状态为 SUCCEEDED
6. Athena 查询到新数据

---

## 9. 成本对比

### 9.1 详细成本分析

#### 实时管道（当前）

| 服务 | 用量 | 月费用 |
|------|------|--------|
| IoT Core 消息 | ~50M 条 | ~¥50 |
| Lambda (s3tables-writer) | ~50M 调用, 平均 3s | ~¥200 |
| Lambda (alarm-processor) | ~50M 调用, 平均 0.5s | ~¥30 |
| S3 Tables 存储 | ~5 GB | ~¥5 |
| Athena 查询 | ~10 GB 扫描 | ~¥50 |
| QuickSight | 1 用户 | ~¥150 |
| **合计** | | **~¥485/月** |

#### 批量管道（新方案）

| 服务 | 用量 | 月费用 |
|------|------|--------|
| S3 原始数据存储 | ~5 GB (30 天保留) | ~¥1 |
| S3 PUT 请求 | ~86K 次/月 | ~¥0.5 |
| Lambda (攒批触发) | ~86K 调用, 128MB, <1s | ~¥0 (免费额度内) |
| Glue ETL | ~288 次/天 × 30 天 = 8640 次, 每次 ~1 min, 2 DPU | ~¥540 |
| S3 Tables 存储 | ~5 GB | ~¥5 |
| Athena 查询 | ~10 GB 扫描 | ~¥50 |
| QuickSight | 1 用户 | ~¥150 |
| **合计** | | **~¥747/月** |

> **注意**：5 分钟 cooldown 下每天最多 288 次 Glue 启动，实际次数取决于数据上传频率。
> 无数据时不会触发（S3 事件驱动），假期/停机时 Glue 费用为零。
> Glue 按 DPU-second 计费，最低 1 分钟。通过增大 cooldown 可显著降低成本（见 9.2）。

### 9.2 成本优化建议

| 优化项 | 节省 | 方法 |
|--------|------|------|
| Glue Flex 执行 | ~50% Glue 费用 | `--execution-class FLEX`（使用空闲容量） |
| 增大 cooldown 到 15min | ~67% Glue 费用 | `COOLDOWN_SECONDS=900`，延迟增大到 ~15 分钟 |
| 增大 cooldown 到 1h | ~92% Glue 费用 | `COOLDOWN_SECONDS=3600`，延迟增大到 ~1 小时 |
| 关闭实时管道 | ~¥280/月 | 停用 DataCollectorAgent + Lambda，仅保留批量管道 |

---

## 10. 迁移与共存策略

### 10.1 并行运行阶段

两条管道同时运行，写入**各自独立的** S3 Tables 桶：

```
Zone1 outbox
    ├── DataCollectorAgent → MQTT → Lambda → S3 Tables windpower-data（实时，保留）
    └── S3UploaderAgent → S3 → Glue → S3 Tables windpower-batch-data（批量，新增）
```

**隔离设计**：两条管道写入不同的 S3 Tables 桶，**不存在数据重复问题**：
- 实时管道 → `windpower-data` 桶（Lambda PyIceberg 写入）
- 批量管道 → `windpower-batch-data` 桶（Glue Iceberg connector 写入）

**优势**：
- 完全隔离，互不干扰，可独立验证
- 可通过 Athena 分别查询两个桶的表进行数据对比
- 验证批量管道稳定后，可选择停用实时管道

### 10.2 切换步骤

1. 部署 S3UploaderAgent，验证数据正确到达 S3
2. 启动 Glue ETL，验证数据写入 S3 Tables
3. Athena 对比两条管道的数据一致性
4. 确认无误后，停用 DataCollectorAgent 的 MQTT 上传功能（或从部署中移除）
5. 停用 IoT Rule（rule_turbine_to_s3tables 等）
6. 停用 Lambda（s3tables-writer）

---

## 11. 实施计划

| 阶段 | 内容 | 依赖 |
|------|------|------|
| **Phase 1** | 创建 S3 原始数据桶 + 生命周期规则 | AWS 账号权限 |
| **Phase 2** | 更新 Greengrass TES 角色（S3 PutObject 权限） | Phase 1 |
| **Phase 3** | 开发 S3UploaderAgent 组件，部署到 Zone3 | Phase 2 |
| **Phase 4** | 验证 Parquet 数据正确到达 S3（Hive 分区） | Phase 3 |
| **Phase 5** | 创建 Glue IAM 角色 + Lake Formation 授权 | Phase 1 |
| **Phase 6** | 开发 Glue ETL 脚本，创建 Job，手动测试 | Phase 4, 5 |
| **Phase 7** | 部署 Lambda 攒批触发器 + EventBridge S3 事件规则 | Phase 6 |
| **Phase 8** | Athena 验证端到端数据正确性 | Phase 7 |
| **Phase 9** | （可选）停用实时管道，切换到纯批量 | Phase 8 验证通过 |

---

## 12. 注意事项

### 12.1 cn-north-1 Glue + S3 Tables 兼容性（已验证）

> **结论**：cn-north-1 Glue **5.0** + **REST catalog** 方式可成功读写 S3 Tables。

**验证过程中遇到的坑**（按时间顺序）：

| # | 问题 | 错误信息 | 解决方案 |
|---|------|----------|----------|
| 1 | Glue 4.0 不识别 `s3tablescatalog` 多段路径 | `AnalysisException: spark_catalog requires a single-part namespace` | 升级到 **Glue 5.0**，通过 `--conf` 配置独立的 Spark catalog |
| 2 | GlueCatalog 方式找不到表（SHOW TABLES 能列出但 writeTo 报错） | `TABLE_OR_VIEW_NOT_FOUND` | 表通过 S3 Tables API 创建但无 Iceberg schema → Spark `CREATE TABLE IF NOT EXISTS` 创建带 schema 的表 |
| 3 | GlueCatalog CREATE TABLE 需要 warehouse | `Cannot derive default warehouse location, warehouse path must not be null or empty` | 添加 `spark.sql.catalog.s3tables.warehouse` 配置 |
| 4 | GlueCatalog 方式 S3 写入 403 | `Access Denied (Service: S3, Status Code: 403)` | **改用 REST catalog** 方式（直接对接 S3 Tables REST endpoint），绕过 GlueCatalog 的凭证获取问题 |
| 5 | Athena 查询 S3 Tables 权限不足 | `Insufficient permissions to execute the query` | Lake Formation 需要**同时授权 Glue 角色和查询用户**的表权限 |

**最终方案**：
- Glue **5.0**（cn-north-1 已支持）
- **REST catalog**（`spark.sql.catalog.s3tables.type=rest`），直接对接 `https://s3tables.cn-north-1.amazonaws.com.cn/iceberg`
- 表由 Spark `CREATE TABLE IF NOT EXISTS` 自动创建（不需要预先通过 S3 Tables API 创建）
- SigV4 签名：`rest.sigv4-enabled=true`、`rest.signing-name=s3tables`

**不可用的方案**：
- ~~Glue 4.0 + `s3tablescatalog` 联邦 catalog~~ → 多段 namespace 不兼容
- ~~Glue 5.0 + GlueCatalog (`catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog`)~~ → S3 写入 403

### 12.2 Glue Job Bookmark 注意事项

- Bookmark 按文件路径追踪，Hive 分区路径变化不影响
- 如果需要重新处理历史数据，重置 bookmark：`aws glue reset-job-bookmark --job-name batch-etl-jsonl-to-iceberg`
- Bookmark 只在 `create_dynamic_frame.from_options()` 中生效，`spark.read.parquet()` 不支持

### 12.3 S3UploaderAgent 与 DataCollectorAgent 竞态

- S3UploaderAgent **读取但不删除** outbox 文件
- DataCollectorAgent **读取后删除** outbox 文件
- 可能场景：DataCollectorAgent 删除文件后，S3UploaderAgent 尝试读取失败
- 处理方式：S3UploaderAgent 读取失败时跳过（`ssh_read_file` 返回 None → 不标记 marker → 下次重试），如果文件已被删除则标记为已处理

### 12.4 数据一致性

两条管道写入**独立的 S3 Tables 桶**（`windpower-data` vs `windpower-batch-data`），**不存在数据重复问题**。

验证数据一致性方法：通过 Athena 分别查询两个桶的同名表，对比记录数和内容。

### 12.5 Glue 成本控制

- 使用 `--execution-class FLEX` 降低成本（空闲容量优先调度）
- 数据量小时考虑降低触发频率（每小时或每天）
- 监控 Glue Job 运行时间，如果经常 < 30 秒可进一步优化

### 12.6 S3 上传凭证

S3UploaderAgent 使用 `aws s3 cp` 命令上传数据。在 Greengrass 环境中：
- TES 自动注入环境变量 `AWS_CONTAINER_CREDENTIALS_FULL_URI` 和 `AWS_CONTAINER_AUTHORIZATION_TOKEN`
- `aws` CLI 和 `boto3` 都能自动识别 TES 凭证
- 如果 `aws` CLI 未安装，可用 `boto3`（Greengrass SDK 依赖项中已包含）
