# 新能源场站实时数据管道方案

## 1. 背景与目标

### 1.1 现状

当前项目已实现 Greengrass 跨安全区（一区/三区）的组件自动部署和状态同步。但**数据分析管道**尚未落地——边缘采集的风机运行参数、储能 BMS 数据、电网调度信号等，缺少从边缘到云端的实时数据通道和分析可视化能力。

### 1.2 目标

构建端到端的实时数据管道：

```
风机/储能/电网传感器
    ↓ Modbus/IEC104/OPC-UA
边缘网关（Greengrass 采集组件）
    ↓ MQTT
AWS IoT Core
    ↓ IoT Rule
Kinesis Data Streams（实时缓冲）
    ↓
Data Firehose（格式转换 JSON→Iceberg/Parquet）
    ↓
S3 Tables（Apache Iceberg 高性能分析存储）
    ↓
Athena（SQL 查询）+ QuickSight（可视化仪表盘）
```

同时支持云端下发控制指令到边缘设备。

### 1.3 借鉴来源

方案参考 AWS 官方博客 [Real-time fleet tracking using AWS IoT Core, Amazon S3 Tables, and Amazon QuickSight](https://aws.amazon.com/blogs/storage/real-time-fleet-tracking-using-aws-iot-core-amazon-s3-tables-and-amazon-quick-sight/)，将车队追踪场景适配为新能源风储联合场站的实时数据分析。

### 1.4 与现有方案的关系

```
现有方案（已实现）                    本方案（新增）
┌─────────────────────┐            ┌──────────────────────────────┐
│ 组件部署管道         │            │ 数据分析管道                  │
│                     │            │                              │
│ Cloud → Zone3 → Zone1│            │ 传感器 → Edge → IoT Core     │
│ (OTA 远程升级)       │            │ → Kinesis → Firehose         │
│                     │            │ → S3 Tables → Athena         │
│ 状态同步管道         │            │ → QuickSight                 │
│ Zone1 → Zone3 → Cloud│            │                              │
│ (Thing Shadow)       │            │ 控制指令管道                  │
│                     │            │ QuickSight/API → IoT Core    │
│                     │            │ → Edge → 设备                 │
└─────────────────────┘            └──────────────────────────────┘
```

---

## 2. 架构设计

### 2.1 整体架构

```
┌──────────────────────────────────────────────────────────────────────────┐
│                          AWS Cloud (cn-north-1)                          │
│                                                                          │
│  ┌──────────┐   ┌──────────────┐   ┌──────────────┐   ┌──────────────┐  │
│  │ IoT Core │──→│ Kinesis Data │──→│    Data      │──→│  S3 Tables   │  │
│  │          │   │   Streams    │   │  Firehose    │   │  (Iceberg)   │  │
│  │ MQTT路由  │   │ 实时缓冲     │   │ JSON→Parquet │   │ 高性能分析    │  │
│  │ 规则引擎  │   │ 高吞吐       │   │ 自动交付     │   │ 存储         │  │
│  └────┬─────┘   └──────────────┘   └──────────────┘   └──────┬───────┘  │
│       │                                                       │          │
│       │  ┌──────────────┐   ┌──────────────┐   ┌─────────────┴──────┐  │
│       │  │ Thing Shadow │   │   Athena     │   │   QuickSight       │  │
│       │  │ 设备数字孪生  │   │  SQL 查询    │   │  地理空间仪表盘     │  │
│       │  │ 控制指令下发  │   │  历史分析    │   │  实时监控大屏       │  │
│       │  └──────────────┘   └──────────────┘   └────────────────────┘  │
│       │                                                                  │
│       │  ┌──────────────┐   ┌──────────────┐                            │
│       │  │   Lambda     │   │  EventBridge │                            │
│       │  │ 告警/控制逻辑 │   │  定时任务    │                            │
│       │  └──────────────┘   └──────────────┘                            │
└───────┼──────────────────────────────────────────────────────────────────┘
        │ TLS/MQTT
┌───────┼──────────────────────────────────────────────────────────────────┐
│  三区（Zone 3）联网边缘网关                                               │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Greengrass Nucleus                                                │  │
│  │  ├── DataCollectorAgent（数据采集组件）← 本方案新增                  │  │
│  │  │   ├── 从一区接收汇聚数据                                        │  │
│  │  │   ├── 边缘预处理（过滤/聚合/压缩）                               │  │
│  │  │   └── MQTT 发布到 IoT Core                                      │  │
│  │  ├── ControlAgent（控制下发组件）← 本方案新增                       │  │
│  │  │   ├── 订阅 IoT Core 控制指令                                    │  │
│  │  │   └── SSH 转发到一区执行                                        │  │
│  │  ├── TransferAgent（已有：组件传输）                                │  │
│  │  └── 业务组件                                                      │  │
│  └────────────────────────────────────────────────────────────────────┘  │
└───────┼──────────────────────────────────────────────────────────────────┘
        │ SSH/SCP
┌───────┼──────────────────────────────────────────────────────────────────┐
│  一区（Zone 1）离线边缘网关                                               │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  Greengrass Nucleus (离线)                                         │  │
│  │  ├── SensorCollector（传感器采集组件）← 本方案新增                   │  │
│  │  │   ├── Modbus TCP/RTU → 风机 PLC                                 │  │
│  │  │   ├── IEC 104 → 储能 BMS / 电力保护                             │  │
│  │  │   └── OPC-UA → SCADA 系统                                       │  │
│  │  ├── EdgeBuffer（边缘缓存组件）← 本方案新增                        │  │
│  │  │   ├── 本地 SQLite 缓存采集数据                                   │  │
│  │  │   └── 定时写入 /tmp/data-outbox/ 供三区读取                      │  │
│  │  ├── DeployAgent（已有：本地部署）                                  │  │
│  │  └── 业务组件                                                      │  │
│  └────────────────────────────────────────────────────────────────────┘  │
└───────┼──────────────────────────────────────────────────────────────────┘
        │ Modbus/IEC104/OPC-UA
┌───────┼──────────────────────────────────────────────────────────────────┐
│  现场设备层                                                               │
│  风机 PLC │ 储能 BMS │ 并网逆变器 │ 气象站 │ 电能表 │ 保护装置            │
└──────────────────────────────────────────────────────────────────────────┘
```

### 2.2 数据流路径

#### 上行数据流（采集 → 分析）

```
传感器 ──Modbus/IEC104──→ Zone1 SensorCollector
    → EdgeBuffer (SQLite 本地缓存)
    → /tmp/data-outbox/*.jsonl
    ──SSH/SCP──→ Zone3 DataCollectorAgent
    → 边缘预处理（聚合/过滤）
    ──MQTT──→ IoT Core
    ──IoT Rule──→ Kinesis Data Streams
    → Data Firehose (JSON→Iceberg)
    → S3 Tables
    → Athena SQL 查询
    → QuickSight 仪表盘
```

#### 下行控制流（云端 → 设备）

```
运维人员/自动化规则
    → IoT Core MQTT 发布控制指令
    → Zone3 ControlAgent 订阅
    ──SSH──→ Zone1 执行控制命令
    → 设备响应
```

---

## 3. MQTT Topic 设计

```
# 上行数据（边缘 → 云端）
windpower/site/{site_id}/turbine/{device_id}/telemetry    # 风机遥测
windpower/site/{site_id}/ess/{device_id}/telemetry         # 储能遥测
windpower/site/{site_id}/grid/telemetry                    # 并网点数据
windpower/site/{site_id}/weather/telemetry                 # 气象数据

# 告警（边缘 → 云端）
windpower/site/{site_id}/alarm                             # 场站告警

# 下行控制（云端 → 边缘）
windpower/site/{site_id}/turbine/{device_id}/control       # 风机控制
windpower/site/{site_id}/ess/{device_id}/control           # 储能控制
windpower/site/{site_id}/grid/control                      # 并网控制

# 状态回报（复用现有）
greengrass/inner-zone/deploy-status                        # 部署状态（已有）
```

---

## 4. 数据模型设计

### 4.1 风机遥测数据

```json
{
  "site_id": "SITE-HB-001",
  "device_id": "WT-001",
  "device_type": "wind_turbine",
  "timestamp": "2026-04-20T10:30:05.123Z",
  "location": {
    "latitude": 41.8057,
    "longitude": 123.4315
  },
  "measurements": {
    "wind_speed": 8.5,
    "wind_direction": 225,
    "rotor_speed": 12.3,
    "generator_speed": 1200,
    "active_power": 1850.5,
    "reactive_power": 120.3,
    "nacelle_temperature": 42.1,
    "bearing_temperature": 55.3,
    "gearbox_oil_temperature": 48.7,
    "blade_pitch_angle": 5.2,
    "yaw_angle": 223
  },
  "status": "running",
  "alarm_code": null
}
```

### 4.2 储能 BMS 遥测数据

```json
{
  "site_id": "SITE-HB-001",
  "device_id": "ESS-001",
  "device_type": "energy_storage",
  "timestamp": "2026-04-20T10:30:05.456Z",
  "location": {
    "latitude": 41.8060,
    "longitude": 123.4320
  },
  "measurements": {
    "soc": 72.5,
    "soh": 98.2,
    "voltage": 750.3,
    "current": -120.5,
    "active_power": -90.4,
    "cell_max_temperature": 32.1,
    "cell_min_temperature": 28.5,
    "cell_max_voltage": 3.42,
    "cell_min_voltage": 3.38,
    "charge_cycles": 1250
  },
  "status": "discharging",
  "alarm_code": null
}
```

### 4.3 并网点数据

```json
{
  "site_id": "SITE-HB-001",
  "device_id": "GRID-001",
  "device_type": "grid_meter",
  "timestamp": "2026-04-20T10:30:05.789Z",
  "measurements": {
    "grid_frequency": 50.01,
    "grid_voltage_a": 10350,
    "grid_voltage_b": 10380,
    "grid_voltage_c": 10360,
    "active_power_export": 15200,
    "reactive_power": 850,
    "power_factor": 0.998,
    "daily_energy_export": 125600
  },
  "status": "connected"
}
```

### 4.4 控制指令数据

```json
{
  "command_id": "CMD-20260420-001",
  "site_id": "SITE-HB-001",
  "device_id": "ESS-001",
  "device_type": "energy_storage",
  "action": "set_power",
  "parameters": {
    "target_power": -50.0,
    "mode": "discharge",
    "duration_minutes": 60
  },
  "issued_by": "auto_dispatch",
  "timestamp": "2026-04-20T10:30:00Z"
}
```

---

## 5. 实现步骤

### 5.1 Step 1：创建 S3 Tables 存储

创建 Iceberg 表存储场站遥测数据。

```bash
# 创建 S3 Table Bucket
aws s3tables create-table-bucket --region cn-north-1 \
  --name windpower-data

# 创建 namespace
aws s3tables create-namespace \
  --table-bucket-arn arn:aws-cn:s3tables:cn-north-1:{ACCOUNT_ID}:bucket/windpower-data \
  --namespace telemetry

# 创建风机遥测表
aws s3tables create-table --cli-input-json '{
  "tableBucketARN": "arn:aws-cn:s3tables:cn-north-1:{ACCOUNT_ID}:bucket/windpower-data",
  "namespace": "telemetry",
  "name": "turbine_telemetry",
  "format": "ICEBERG",
  "metadata": {
    "iceberg": {
      "schema": {
        "fields": [
          {"name": "site_id", "type": "string", "required": true},
          {"name": "device_id", "type": "string", "required": true},
          {"name": "device_type", "type": "string"},
          {"name": "timestamp", "type": "string"},
          {"name": "location", "type": "string"},
          {"name": "measurements", "type": "string"},
          {"name": "status", "type": "string"},
          {"name": "alarm_code", "type": "string"}
        ]
      }
    }
  }
}'

# 创建储能遥测表
aws s3tables create-table --cli-input-json '{
  "tableBucketARN": "arn:aws-cn:s3tables:cn-north-1:{ACCOUNT_ID}:bucket/windpower-data",
  "namespace": "telemetry",
  "name": "ess_telemetry",
  "format": "ICEBERG",
  "metadata": {
    "iceberg": {
      "schema": {
        "fields": [
          {"name": "site_id", "type": "string", "required": true},
          {"name": "device_id", "type": "string", "required": true},
          {"name": "device_type", "type": "string"},
          {"name": "timestamp", "type": "string"},
          {"name": "location", "type": "string"},
          {"name": "measurements", "type": "string"},
          {"name": "status", "type": "string"},
          {"name": "alarm_code", "type": "string"}
        ]
      }
    }
  }
}'

# 创建并网点数据表
aws s3tables create-table --cli-input-json '{
  "tableBucketARN": "arn:aws-cn:s3tables:cn-north-1:{ACCOUNT_ID}:bucket/windpower-data",
  "namespace": "telemetry",
  "name": "grid_telemetry",
  "format": "ICEBERG",
  "metadata": {
    "iceberg": {
      "schema": {
        "fields": [
          {"name": "site_id", "type": "string", "required": true},
          {"name": "device_id", "type": "string", "required": true},
          {"name": "device_type", "type": "string"},
          {"name": "timestamp", "type": "string"},
          {"name": "measurements", "type": "string"},
          {"name": "status", "type": "string"}
        ]
      }
    }
  }
}'
```

### 5.2 Step 2：配置 IAM 角色

```bash
# Firehose 角色
aws iam create-role --region cn-north-1 \
  --role-name role_firehose_windpower \
  --assume-role-policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Principal": {"Service": "firehose.amazonaws.com"},
      "Action": "sts:AssumeRole"
    }]
  }'

# Firehose 策略（Glue Catalog + S3 + Kinesis + LakeFormation + Logs）
aws iam create-policy --region cn-north-1 \
  --policy-name policy_firehose_windpower \
  --policy-document '{
    "Version": "2012-10-17",
    "Statement": [
      {
        "Sid": "S3TableAccessViaGlueFederation",
        "Effect": "Allow",
        "Action": ["glue:GetTable", "glue:GetDatabase", "glue:UpdateTable"],
        "Resource": [
          "arn:aws-cn:glue:cn-north-1:{ACCOUNT_ID}:catalog/s3tablescatalog/*",
          "arn:aws-cn:glue:cn-north-1:{ACCOUNT_ID}:catalog/s3tablescatalog",
          "arn:aws-cn:glue:cn-north-1:{ACCOUNT_ID}:catalog",
          "arn:aws-cn:glue:cn-north-1:{ACCOUNT_ID}:database/*",
          "arn:aws-cn:glue:cn-north-1:{ACCOUNT_ID}:table/*/*"
        ]
      },
      {
        "Sid": "S3ErrorBucket",
        "Effect": "Allow",
        "Action": ["s3:AbortMultipartUpload", "s3:GetBucketLocation", "s3:GetObject",
                   "s3:ListBucket", "s3:ListBucketMultipartUploads", "s3:PutObject"],
        "Resource": "*"
      },
      {
        "Sid": "KinesisSource",
        "Effect": "Allow",
        "Action": ["kinesis:DescribeStream", "kinesis:GetShardIterator",
                   "kinesis:GetRecords", "kinesis:ListShards"],
        "Resource": "*"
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
        "Action": ["logs:PutLogEvents"],
        "Resource": "*"
      }
    ]
  }'

aws iam attach-role-policy --region cn-north-1 \
  --role-name role_firehose_windpower \
  --policy-arn "arn:aws-cn:iam::{ACCOUNT_ID}:policy/policy_firehose_windpower"
```

### 5.3 Step 3：启用 S3 Tables 集成 & 配置 Lake Formation 权限

#### 5.3.1 创建 Lake Formation 注册角色

S3 Tables 需要通过 Lake Formation 注册到 Glue Federated Catalog。注册用的 IAM Role 信任策略**必须包含 3 个 STS Action**，否则会报 `Unable to assume role` 错误。

> **踩坑记录**：仅有 `sts:AssumeRole` 不够，Lake Formation federation 还需要 `sts:SetContext` 和 `sts:SetSourceIdentity` 来传递联邦上下文。

```bash
# 创建 Lake Formation S3 Tables 注册角色
aws iam create-role --region cn-north-1 \
  --role-name LakeFormationS3TablesRole \
  --assume-role-policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Principal": {"Service": "lakeformation.amazonaws.com"},
      "Action": [
        "sts:AssumeRole",
        "sts:SetContext",
        "sts:SetSourceIdentity"
      ]
    }]
  }'

# 附加 S3 Tables 权限
aws iam put-role-policy --role-name LakeFormationS3TablesRole \
  --policy-name S3TablesAccess \
  --policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Action": "s3tables:*",
      "Resource": "*"
    }]
  }'
```

#### 5.3.2 启用 S3 Tables 集成（Console 操作）

> **注意**：cn-north-1 暂不支持通过 CLI `glue create-catalog` 创建 Federated Catalog（缺少 FEDERATED connection type），需通过 Console 启用。

1. 打开 **Lake Formation Console** → 左侧菜单 **S3 Table integration**（或 Catalogs）
2. 点 **Enable S3 Table integration**
3. **Select a role to register** → 选 `LakeFormationS3TablesRole`
4. **勾选** "Allow external engines to access data in Amazon S3 locations with full table access"（允许 Firehose 等外部引擎访问）
5. 点 **Enable**

启用后，所有 S3 Table Bucket 自动出现在 Glue Data Catalog 的 `s3tablescatalog` 联邦 catalog 下。

#### 5.3.3 验证 Catalog 层级

> **踩坑记录**：`s3tablescatalog` 是顶层联邦 catalog，每个 Table Bucket 是子 catalog。查询 database 和授权时必须使用**子 catalog ID**。

```bash
# ❌ 错误：使用顶层 catalog
aws glue get-databases --catalog-id "{ACCOUNT_ID}:s3tablescatalog"

# ✅ 正确：使用子 catalog（Table Bucket 名称）
aws glue get-databases --catalog-id "{ACCOUNT_ID}:s3tablescatalog/windpower-data"

# 预期输出包含 telemetry 数据库
```

#### 5.3.4 授权 Firehose 角色

```bash
# 授权 Firehose 角色访问 telemetry 数据库
aws lakeformation grant-permissions --region cn-north-1 \
  --principal DataLakePrincipalIdentifier=arn:aws-cn:iam::{ACCOUNT_ID}:role/role_firehose_windpower \
  --permissions ALL \
  --resource '{
    "Database": {
      "CatalogId": "{ACCOUNT_ID}:s3tablescatalog/windpower-data",
      "Name": "telemetry"
    }
  }'

# 授权 Firehose 角色访问各 Iceberg 表
for TABLE in turbine_telemetry ess_telemetry grid_telemetry; do
  aws lakeformation grant-permissions --region cn-north-1 \
    --principal DataLakePrincipalIdentifier=arn:aws-cn:iam::{ACCOUNT_ID}:role/role_firehose_windpower \
    --permissions ALL \
    --resource "{
      \"Table\": {
        \"CatalogId\": \"{ACCOUNT_ID}:s3tablescatalog/windpower-data\",
        \"DatabaseName\": \"telemetry\",
        \"Name\": \"${TABLE}\"
      }
    }"
done
```

### 5.4 Step 4：创建 Kinesis Data Streams

```bash
# 风机数据流
aws kinesis create-stream --region cn-north-1 \
  --stream-name kds_turbine_telemetry \
  --stream-mode-details StreamMode=PROVISIONED \
  --shard-count 2

# 储能数据流
aws kinesis create-stream --region cn-north-1 \
  --stream-name kds_ess_telemetry \
  --stream-mode-details StreamMode=PROVISIONED \
  --shard-count 1

# 并网数据流
aws kinesis create-stream --region cn-north-1 \
  --stream-name kds_grid_telemetry \
  --stream-mode-details StreamMode=PROVISIONED \
  --shard-count 1
```

### 5.5 Step 5：创建 Data Firehose 交付流

在 Data Firehose 控制台创建三个交付流：

| Firehose Stream | Source | Destination Table | Kinesis Stream |
|----------------|--------|-------------------|----------------|
| firehose_turbine | kds_turbine_telemetry | turbine_telemetry | kds_turbine_telemetry |
| firehose_ess | kds_ess_telemetry | ess_telemetry | kds_ess_telemetry |
| firehose_grid | kds_grid_telemetry | grid_telemetry | kds_grid_telemetry |

每个 Firehose 的 Destination settings：
- Source: Amazon Kinesis Data Streams
- Destination: Apache Iceberg Tables
- Unique key 配置示例（以风机为例）：

```json
[{
  "DestinationTableName": "turbine_telemetry",
  "DestinationDatabaseName": "telemetry",
  "S3ErrorOutputPrefix": "s3error/turbine/"
}]
```

### 5.6 Step 6：创建 IoT Core 规则

```bash
# 风机遥测 → Kinesis
aws iot create-topic-rule --region cn-north-1 \
  --rule-name rule_turbine_to_kds \
  --topic-rule-payload '{
    "sql": "SELECT * FROM '\''windpower/site/+/turbine/+/telemetry'\''",
    "actions": [{
      "kinesis": {
        "streamName": "kds_turbine_telemetry",
        "partitionKey": "${device_id}",
        "roleArn": "arn:aws-cn:iam::{ACCOUNT_ID}:role/role_iotrule_kds"
      }
    }],
    "errorAction": {
      "republish": {
        "topic": "windpower/error",
        "roleArn": "arn:aws-cn:iam::{ACCOUNT_ID}:role/role_iotrule_republish"
      }
    },
    "ruleDisabled": false
  }'

# 储能遥测 → Kinesis
aws iot create-topic-rule --region cn-north-1 \
  --rule-name rule_ess_to_kds \
  --topic-rule-payload '{
    "sql": "SELECT * FROM '\''windpower/site/+/ess/+/telemetry'\''",
    "actions": [{
      "kinesis": {
        "streamName": "kds_ess_telemetry",
        "partitionKey": "${device_id}",
        "roleArn": "arn:aws-cn:iam::{ACCOUNT_ID}:role/role_iotrule_kds"
      }
    }],
    "ruleDisabled": false
  }'

# 并网数据 → Kinesis
aws iot create-topic-rule --region cn-north-1 \
  --rule-name rule_grid_to_kds \
  --topic-rule-payload '{
    "sql": "SELECT * FROM '\''windpower/site/+/grid/telemetry'\''",
    "actions": [{
      "kinesis": {
        "streamName": "kds_grid_telemetry",
        "partitionKey": "${site_id}",
        "roleArn": "arn:aws-cn:iam::{ACCOUNT_ID}:role/role_iotrule_kds"
      }
    }],
    "ruleDisabled": false
  }'
```

---

## 6. 边缘组件实现

### 6.1 一区：SensorCollector 组件

采集风机/储能/电网传感器数据，缓存到本地，定时输出到 `/tmp/data-outbox/`。


#### 6.1.1 代码：sensor-collector-1.0.0.py

```python
#!/usr/bin/env python3
"""
SensorCollector v1.0.0 — 一区传感器数据采集组件
运行在 Zone1 离线 Greengrass Core 上
采集风机 PLC (Modbus)、储能 BMS (IEC104)、电网数据
缓存到本地 SQLite，定时输出到 /tmp/data-outbox/ 供三区读取
"""
import json
import os
import time
import sqlite3
import struct
import socket
from datetime import datetime, timezone

# ─── 配置 ───
SITE_ID = os.environ.get("SITE_ID", "SITE-HB-001")
OUTBOX_DIR = "/tmp/data-outbox"
DB_PATH = "/tmp/sensor-data/telemetry.db"
COLLECT_INTERVAL = 5       # 采集间隔（秒）
FLUSH_INTERVAL = 30        # 输出间隔（秒）
MAX_BATCH_SIZE = 100       # 每批最大记录数

LOG = "[SensorCollector v1.0.0]"

# ─── Modbus TCP 简易客户端（风机 PLC） ───
TURBINE_DEVICES = [
    {"device_id": "WT-001", "ip": "192.168.1.101", "port": 502},
    {"device_id": "WT-002", "ip": "192.168.1.102", "port": 502},
]

# Modbus 寄存器映射（示例）
TURBINE_REGISTERS = {
    "wind_speed":           (0,  1, 0.1),   # 起始地址, 数量, 缩放因子
    "wind_direction":       (2,  1, 1),
    "rotor_speed":          (4,  1, 0.1),
    "active_power":         (6,  2, 0.1),   # 32位
    "nacelle_temperature":  (10, 1, 0.1),
    "bearing_temperature":  (12, 1, 0.1),
    "blade_pitch_angle":    (14, 1, 0.1),
}

ESS_DEVICES = [
    {"device_id": "ESS-001", "ip": "192.168.2.101", "port": 502},
]

ESS_REGISTERS = {
    "soc":                  (0,  1, 0.1),
    "soh":                  (2,  1, 0.1),
    "voltage":              (4,  2, 0.1),
    "current":              (8,  2, 0.1),
    "active_power":         (12, 2, 0.1),
    "cell_max_temperature": (16, 1, 0.1),
    "cell_min_temperature": (18, 1, 0.1),
}


def modbus_read_holding_registers(ip, port, start, count, unit_id=1, timeout=3):
    """Modbus TCP Function Code 03: Read Holding Registers"""
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(timeout)
        sock.connect((ip, port))

        # MBAP Header + PDU
        transaction_id = 1
        protocol_id = 0
        length = 6
        pdu = struct.pack(">BHHH", 0x03, start, count, 0, 0)[:5]
        request = struct.pack(">HHHBB", transaction_id, protocol_id,
                              length, unit_id, 0x03)
        request += struct.pack(">HH", start, count)

        sock.send(request)
        response = sock.recv(256)
        sock.close()

        if len(response) < 9:
            return None
        byte_count = response[8]
        values = []
        for i in range(count):
            offset = 9 + i * 2
            if offset + 2 <= len(response):
                values.append(struct.unpack(">H", response[offset:offset+2])[0])
        return values
    except Exception as e:
        print(f"{LOG} Modbus error {ip}:{port} - {e}", flush=True)
        return None


def collect_turbine(device):
    """采集单台风机数据"""
    measurements = {}
    for name, (start, count, scale) in TURBINE_REGISTERS.items():
        values = modbus_read_holding_registers(
            device["ip"], device["port"], start, count
        )
        if values:
            if count == 1:
                measurements[name] = values[0] * scale
            else:
                raw = (values[0] << 16) | values[1]
                measurements[name] = raw * scale

    if not measurements:
        return None

    return {
        "site_id": SITE_ID,
        "device_id": device["device_id"],
        "device_type": "wind_turbine",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "location": json.dumps({"latitude": 41.8057, "longitude": 123.4315}),
        "measurements": json.dumps(measurements),
        "status": "running" if measurements.get("active_power", 0) > 0 else "standby",
        "alarm_code": None
    }


def collect_ess(device):
    """采集单台储能数据"""
    measurements = {}
    for name, (start, count, scale) in ESS_REGISTERS.items():
        values = modbus_read_holding_registers(
            device["ip"], device["port"], start, count
        )
        if values:
            if count == 1:
                measurements[name] = values[0] * scale
            else:
                raw = (values[0] << 16) | values[1]
                measurements[name] = raw * scale

    if not measurements:
        return None

    soc = measurements.get("soc", 0)
    power = measurements.get("active_power", 0)
    status = "charging" if power > 0 else "discharging" if power < 0 else "idle"

    return {
        "site_id": SITE_ID,
        "device_id": device["device_id"],
        "device_type": "energy_storage",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "location": json.dumps({"latitude": 41.8060, "longitude": 123.4320}),
        "measurements": json.dumps(measurements),
        "status": status,
        "alarm_code": None
    }


# ─── SQLite 缓存 ───
def init_db():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS telemetry (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            data TEXT NOT NULL,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP,
            flushed INTEGER DEFAULT 0
        )
    """)
    conn.commit()
    return conn


def buffer_record(conn, record):
    conn.execute("INSERT INTO telemetry (data) VALUES (?)",
                 (json.dumps(record, ensure_ascii=False),))
    conn.commit()


def flush_to_outbox(conn):
    """将未输出的记录写入 /tmp/data-outbox/ 供三区 SSH 读取"""
    os.makedirs(OUTBOX_DIR, exist_ok=True)
    cursor = conn.execute(
        "SELECT id, data FROM telemetry WHERE flushed = 0 ORDER BY id LIMIT ?",
        (MAX_BATCH_SIZE,)
    )
    rows = cursor.fetchall()
    if not rows:
        return 0

    ts = datetime.now().strftime("%Y%m%d%H%M%S")
    filename = f"{OUTBOX_DIR}/batch-{ts}.jsonl"
    ids = []
    with open(filename, "w") as f:
        for row_id, data in rows:
            f.write(data + "\n")
            ids.append(row_id)

    os.chmod(filename, 0o666)
    placeholders = ",".join("?" * len(ids))
    conn.execute(f"UPDATE telemetry SET flushed = 1 WHERE id IN ({placeholders})", ids)
    conn.commit()

    # 清理已输出超过 1 小时的记录
    conn.execute("DELETE FROM telemetry WHERE flushed = 1 AND created_at < datetime('now', '-1 hour')")
    conn.commit()

    print(f"{LOG} Flushed {len(ids)} records to {filename}", flush=True)
    return len(ids)


# ─── 主循环 ───
def main():
    print(f"{LOG} Started - site={SITE_ID}", flush=True)
    conn = init_db()
    last_flush = time.time()

    while True:
        try:
            # 采集风机
            for device in TURBINE_DEVICES:
                record = collect_turbine(device)
                if record:
                    buffer_record(conn, record)

            # 采集储能
            for device in ESS_DEVICES:
                record = collect_ess(device)
                if record:
                    buffer_record(conn, record)

            # 定时输出到 outbox
            if time.time() - last_flush >= FLUSH_INTERVAL:
                flush_to_outbox(conn)
                last_flush = time.time()

            time.sleep(COLLECT_INTERVAL)

        except Exception as e:
            print(f"{LOG} Error: {e}", flush=True)
            time.sleep(COLLECT_INTERVAL)


if __name__ == "__main__":
    main()
```

#### 6.1.2 Recipe：sensor-collector-recipe-1.0.0.yaml

```yaml
RecipeFormatVersion: '2020-01-25'
ComponentName: com.example.SensorCollector
ComponentVersion: '1.0.0'
ComponentDescription: '一区传感器数据采集 - Modbus/IEC104 → SQLite 缓存 → outbox'
ComponentPublisher: System
ComponentConfiguration:
  DefaultConfiguration:
    siteId: "SITE-HB-001"
Manifests:
  - Platform:
      os: linux
    Lifecycle:
      Setenv:
        SITE_ID: "{configuration:/siteId}"
      Run: python3 -u {artifacts:path}/sensor-collector-1.0.0.py
```

### 6.2 三区：DataCollectorAgent 组件

从一区读取数据，预处理后通过 MQTT 发布到 IoT Core。

#### 6.2.1 代码：data-collector-agent-1.0.0.py

```python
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
from datetime import datetime, timezone

# ─── 配置 ───
ZONE1_IP = os.environ.get("ZONE1_IP", "10.0.2.40")
SSH_KEY = "/home/ec2-user/.ssh/zone3_to_zone1"
SSH_USER = "ec2-user"
OUTBOX_DIR = "/tmp/data-outbox"
POLL_INTERVAL = 10  # 轮询间隔（秒）

LOG = "[DataCollectorAgent v1.0.0]"


def ssh_list_outbox():
    """列出一区 outbox 中的文件"""
    cmd = [
        "sudo", "-u", "ec2-user",
        "ssh", "-i", SSH_KEY,
        "-o", "StrictHostKeyChecking=no",
        "-o", "ConnectTimeout=5",
        f"{SSH_USER}@{ZONE1_IP}",
        f"ls {OUTBOX_DIR}/*.jsonl 2>/dev/null"
    ]
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
    if result.returncode != 0 or not result.stdout.strip():
        return []
    return result.stdout.strip().split("\n")


def ssh_read_file(filepath):
    """SSH 读取一区文件内容"""
    cmd = [
        "sudo", "-u", "ec2-user",
        "ssh", "-i", SSH_KEY,
        "-o", "StrictHostKeyChecking=no",
        f"{SSH_USER}@{ZONE1_IP}",
        f"cat {filepath}"
    ]
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
    if result.returncode != 0:
        return None
    return result.stdout


def ssh_delete_file(filepath):
    """SSH 删除一区已读取的文件"""
    cmd = [
        "sudo", "-u", "ec2-user",
        "ssh", "-i", SSH_KEY,
        "-o", "StrictHostKeyChecking=no",
        f"{SSH_USER}@{ZONE1_IP}",
        f"rm -f {filepath}"
    ]
    subprocess.run(cmd, capture_output=True, timeout=10)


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
    """处理一个 batch 文件的内容"""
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
```

#### 6.2.2 Recipe：data-collector-agent-recipe-1.0.0.yaml

```yaml
RecipeFormatVersion: '2020-01-25'
ComponentName: com.example.DataCollectorAgent
ComponentVersion: '1.0.0'
ComponentDescription: '三区数据上行 - SSH读取一区数据 → MQTT发布到IoT Core'
ComponentPublisher: System
ComponentConfiguration:
  DefaultConfiguration:
    zone1Ip: "10.0.2.40"
    accessControl:
      aws.greengrass.ipc.mqttproxy:
        com.example.DataCollectorAgent:mqttproxy:1:
          policyDescription: "允许发布场站遥测数据到 IoT Core"
          operations:
            - "aws.greengrass#PublishToIoTCore"
          resources:
            - "windpower/site/+/turbine/+/telemetry"
            - "windpower/site/+/ess/+/telemetry"
            - "windpower/site/+/grid/telemetry"
            - "windpower/site/+/weather/telemetry"
Manifests:
  - Platform:
      os: linux
    Lifecycle:
      Setenv:
        ZONE1_IP: "{configuration:/zone1Ip}"
      Run: python3 -u {artifacts:path}/data-collector-agent-1.0.0.py
```

### 6.3 三区：ControlAgent 组件

订阅云端控制指令，通过 SSH 转发到一区执行。

#### 6.3.1 代码：control-agent-1.0.0.py

```python
#!/usr/bin/env python3
"""
ControlAgent v1.0.0 — 三区控制下发组件
订阅 IoT Core 控制指令 → SSH 转发到一区执行
"""
import json
import os
import subprocess
import time
import traceback

ZONE1_IP = os.environ.get("ZONE1_IP", "10.0.2.40")
SSH_KEY = "/home/ec2-user/.ssh/zone3_to_zone1"
SSH_USER = "ec2-user"
CONTROL_DIR = "/tmp/control-inbox"  # 一区控制指令目录

LOG = "[ControlAgent v1.0.0]"


def on_control_message(topic, payload):
    """处理控制指令"""
    try:
        cmd = json.loads(payload)
        command_id = cmd.get("command_id", "unknown")
        device_id = cmd.get("device_id", "unknown")
        action = cmd.get("action", "unknown")

        print(f"{LOG} Received control: {command_id} → {device_id} action={action}", flush=True)

        # 将控制指令写入一区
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
            ssh_cmd, input=cmd_json, capture_output=True,
            text=True, timeout=10
        )

        if result.returncode == 0:
            print(f"{LOG} Control forwarded: {command_id}", flush=True)
            # 回报执行状态
            report_control_status(command_id, "forwarded")
        else:
            print(f"{LOG} Control forward failed: {result.stderr}", flush=True)
            report_control_status(command_id, "failed", result.stderr)

    except Exception as e:
        print(f"{LOG} Control error: {e}", flush=True)
        traceback.print_exc()


def report_control_status(command_id, status, error=None):
    """回报控制指令执行状态"""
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
    """订阅 IoT Core 控制 topic"""
    from awsiot.greengrasscoreipc import connect
    from awsiot.greengrasscoreipc.model import (
        SubscribeToIoTCoreRequest, QOS, IoTCoreMessage
    )
    import awsiot.greengrasscoreipc.client as client

    print(f"{LOG} Started - subscribing to control topics", flush=True)

    ipc = connect()

    class ControlHandler(client.SubscribeToIoTCoreStreamHandler):
        def on_stream_event(self, event: IoTCoreMessage):
            topic = event.message.topic_name
            payload = event.message.payload.decode("utf-8")
            on_control_message(topic, payload)

        def on_stream_error(self, error):
            print(f"{LOG} Stream error: {error}", flush=True)
            return True

    # 订阅所有控制 topic
    for pattern in [
        "windpower/site/+/turbine/+/control",
        "windpower/site/+/ess/+/control",
        "windpower/site/+/grid/control",
    ]:
        request = SubscribeToIoTCoreRequest(
            topic_name=pattern,
            qos=QOS.AT_LEAST_ONCE
        )
        handler = ControlHandler()
        ipc.new_subscribe_to_iot_core(handler).activate(request)
        print(f"{LOG} Subscribed: {pattern}", flush=True)

    # 保持运行
    while True:
        time.sleep(60)


if __name__ == "__main__":
    main()
```

#### 6.3.2 Recipe：control-agent-recipe-1.0.0.yaml

```yaml
RecipeFormatVersion: '2020-01-25'
ComponentName: com.example.ControlAgent
ComponentVersion: '1.0.0'
ComponentDescription: '三区控制下发 - 订阅IoT Core控制指令 → SSH转发到一区'
ComponentPublisher: System
ComponentConfiguration:
  DefaultConfiguration:
    zone1Ip: "10.0.2.40"
    accessControl:
      aws.greengrass.ipc.mqttproxy:
        com.example.ControlAgent:mqttproxy:1:
          policyDescription: "订阅控制指令 + 回报执行状态"
          operations:
            - "aws.greengrass#SubscribeToIoTCore"
            - "aws.greengrass#PublishToIoTCore"
          resources:
            - "windpower/site/+/turbine/+/control"
            - "windpower/site/+/ess/+/control"
            - "windpower/site/+/grid/control"
            - "windpower/control/status"
Manifests:
  - Platform:
      os: linux
    Lifecycle:
      Setenv:
        ZONE1_IP: "{configuration:/zone1Ip}"
      Run: python3 -u {artifacts:path}/control-agent-1.0.0.py
    Dependencies:
      aws.greengrass.Nucleus:
        VersionRequirement: ">=2.6.0"
```


---

## 7. 云端分析与可视化

### 7.1 Athena 查询示例

```sql
-- 验证数据是否到达 S3 Tables
SELECT * FROM "s3tablescatalog/windpower-data"."telemetry"."turbine_telemetry" LIMIT 10;

-- 风机实时功率查询（最近 1 小时）
SELECT
    device_id,
    timestamp,
    CAST(json_extract(measurements, '$.active_power') AS DECIMAL(10,2)) AS active_power,
    CAST(json_extract(measurements, '$.wind_speed') AS DECIMAL(10,2)) AS wind_speed,
    status
FROM "s3tablescatalog/windpower-data"."telemetry"."turbine_telemetry"
WHERE timestamp > date_add('hour', -1, now())
ORDER BY timestamp DESC;

-- 储能 SOC 趋势
SELECT
    device_id,
    timestamp,
    CAST(json_extract(measurements, '$.soc') AS DECIMAL(10,2)) AS soc,
    CAST(json_extract(measurements, '$.active_power') AS DECIMAL(10,2)) AS power,
    status
FROM "s3tablescatalog/windpower-data"."telemetry"."ess_telemetry"
WHERE timestamp > date_add('hour', -24, now())
ORDER BY timestamp;

-- 场站日发电量统计
SELECT
    site_id,
    DATE(timestamp) AS date,
    MAX(CAST(json_extract(measurements, '$.daily_energy_export') AS DECIMAL(12,2))) AS daily_energy_kwh
FROM "s3tablescatalog/windpower-data"."telemetry"."grid_telemetry"
GROUP BY site_id, DATE(timestamp)
ORDER BY date DESC;

-- 风机功率曲线偏差分析（风速 vs 功率）
SELECT
    device_id,
    ROUND(CAST(json_extract(measurements, '$.wind_speed') AS DECIMAL(10,1)), 0) AS wind_speed_bin,
    AVG(CAST(json_extract(measurements, '$.active_power') AS DECIMAL(10,2))) AS avg_power,
    COUNT(*) AS sample_count
FROM "s3tablescatalog/windpower-data"."telemetry"."turbine_telemetry"
WHERE timestamp > date_add('day', -7, now())
GROUP BY device_id, ROUND(CAST(json_extract(measurements, '$.wind_speed') AS DECIMAL(10,1)), 0)
ORDER BY device_id, wind_speed_bin;

-- 储能充放电统计
SELECT
    device_id,
    DATE(timestamp) AS date,
    SUM(CASE WHEN status = 'charging' THEN 1 ELSE 0 END) AS charge_samples,
    SUM(CASE WHEN status = 'discharging' THEN 1 ELSE 0 END) AS discharge_samples,
    AVG(CAST(json_extract(measurements, '$.soc') AS DECIMAL(10,2))) AS avg_soc
FROM "s3tablescatalog/windpower-data"."telemetry"."ess_telemetry"
GROUP BY device_id, DATE(timestamp)
ORDER BY date DESC;
```

### 7.2 QuickSight 仪表盘设计

#### 7.2.1 授权 QuickSight 访问 S3 Tables

```bash
# 给 QuickSight 服务角色添加 Glue Catalog 权限
aws iam put-role-policy --region cn-north-1 \
  --role-name aws-quicksight-service-role-v0 \
  --policy-name policy_quicksight_s3tables \
  --policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Action": "glue:GetCatalog",
      "Resource": "*"
    }]
  }'

# 授权 QuickSight 用户访问 Iceberg 表
aws lakeformation grant-permissions --region cn-north-1 \
  --principal DataLakePrincipalIdentifier=arn:aws-cn:quicksight:cn-north-1:{ACCOUNT_ID}:user/default/Admin/{USER} \
  --permissions ALL \
  --resource '{
    "Table": {
      "CatalogId": "{ACCOUNT_ID}:s3tablescatalog/windpower-data",
      "DatabaseName": "telemetry",
      "Name": "turbine_telemetry"
    }
  }'
```

#### 7.2.2 数据集 Custom SQL

```sql
-- 风机监控数据集
SELECT
    site_id,
    device_id,
    timestamp,
    CAST(json_extract(location, '$.latitude') AS DECIMAL(12,5)) AS latitude,
    CAST(json_extract(location, '$.longitude') AS DECIMAL(12,5)) AS longitude,
    CAST(json_extract(measurements, '$.wind_speed') AS DECIMAL(10,2)) AS wind_speed,
    CAST(json_extract(measurements, '$.active_power') AS DECIMAL(10,2)) AS active_power,
    CAST(json_extract(measurements, '$.nacelle_temperature') AS DECIMAL(10,2)) AS nacelle_temp,
    CAST(json_extract(measurements, '$.bearing_temperature') AS DECIMAL(10,2)) AS bearing_temp,
    status
FROM "s3tablescatalog/windpower-data".telemetry.turbine_telemetry

-- 储能监控数据集
SELECT
    site_id,
    device_id,
    timestamp,
    CAST(json_extract(location, '$.latitude') AS DECIMAL(12,5)) AS latitude,
    CAST(json_extract(location, '$.longitude') AS DECIMAL(12,5)) AS longitude,
    CAST(json_extract(measurements, '$.soc') AS DECIMAL(10,2)) AS soc,
    CAST(json_extract(measurements, '$.active_power') AS DECIMAL(10,2)) AS active_power,
    CAST(json_extract(measurements, '$.cell_max_temperature') AS DECIMAL(10,2)) AS cell_max_temp,
    CAST(json_extract(measurements, '$.voltage') AS DECIMAL(10,2)) AS voltage,
    status
FROM "s3tablescatalog/windpower-data".telemetry.ess_telemetry
```

#### 7.2.3 仪表盘布局

| 仪表盘 | 可视化组件 | 数据源 |
|--------|-----------|--------|
| 场站总览 | 地图（设备位置 + 状态颜色）、KPI 卡片（总功率/总发电量/设备在线率） | turbine + ess + grid |
| 风机监控 | 功率曲线（风速 vs 功率散点图）、温度趋势、单机详情表 | turbine_telemetry |
| 储能监控 | SOC 趋势折线图、充放电功率柱状图、电池温度热力图 | ess_telemetry |
| 并网监控 | 日发电量柱状图、功率因数趋势、电网频率/电压实时值 | grid_telemetry |
| 告警中心 | 告警列表（时间/设备/类型/级别）、告警趋势、Top 告警设备 | alarm 数据 |

---

## 8. 告警与自动控制

### 8.1 告警 Lambda

```python
"""
alarm-processor Lambda — 处理场站告警
由 IoT Rule 触发，监听 windpower/site/+/alarm topic
"""
import json
import boto3
from datetime import datetime

sns = boto3.client("sns")
iot = boto3.client("iot-data")

ALARM_TOPIC_ARN = "arn:aws-cn:sns:cn-north-1:{ACCOUNT_ID}:windpower-alarms"

# 告警规则
ALARM_RULES = {
    "bearing_temperature": {"threshold": 80, "level": "P1", "msg": "轴承温度过高"},
    "nacelle_temperature": {"threshold": 65, "level": "P2", "msg": "机舱温度偏高"},
    "cell_max_temperature": {"threshold": 45, "level": "P1", "msg": "电池温度过高"},
    "soc": {"threshold_low": 5, "level": "P1", "msg": "SOC 过低"},
}


def lambda_handler(event, context):
    site_id = event.get("site_id")
    device_id = event.get("device_id")
    measurements = event.get("measurements", {})
    if isinstance(measurements, str):
        measurements = json.loads(measurements)

    alarms = []
    for metric, rule in ALARM_RULES.items():
        value = measurements.get(metric)
        if value is None:
            continue
        if "threshold" in rule and value > rule["threshold"]:
            alarms.append({
                "metric": metric, "value": value,
                "threshold": rule["threshold"],
                "level": rule["level"], "msg": rule["msg"]
            })
        if "threshold_low" in rule and value < rule["threshold_low"]:
            alarms.append({
                "metric": metric, "value": value,
                "threshold": rule["threshold_low"],
                "level": rule["level"], "msg": rule["msg"]
            })

    for alarm in alarms:
        # 发送 SNS 通知
        sns.publish(
            TopicArn=ALARM_TOPIC_ARN,
            Subject=f"[{alarm['level']}] {site_id}/{device_id} - {alarm['msg']}",
            Message=json.dumps({
                "site_id": site_id,
                "device_id": device_id,
                "alarm": alarm,
                "timestamp": datetime.utcnow().isoformat() + "Z"
            }, ensure_ascii=False)
        )

    return {"alarms_triggered": len(alarms)}
```

### 8.2 自动储能调度 Lambda（示例）

```python
"""
ess-auto-dispatch Lambda — 储能自动调度
EventBridge 定时触发（每 15 分钟），根据电价和 SOC 自动下发充放电指令
"""
import json
import boto3
from datetime import datetime

iot = boto3.client("iot-data")

def lambda_handler(event, context):
    # 读取储能当前状态（从 Thing Shadow）
    shadow = iot.get_thing_shadow(thingName="Zone3ProxyDevice")
    state = json.loads(shadow["payload"].read())

    # 简化的调度逻辑示例
    current_hour = datetime.utcnow().hour + 8  # UTC+8
    soc = 50  # 从实际数据获取

    if 0 <= current_hour < 7:
        # 谷电时段 → 充电
        action = "charge"
        target_power = 50.0
    elif 10 <= current_hour < 12 or 18 <= current_hour < 21:
        # 峰电时段 → 放电
        action = "discharge"
        target_power = -80.0
    else:
        action = "idle"
        target_power = 0

    if action != "idle":
        command = {
            "command_id": f"AUTO-{datetime.utcnow().strftime('%Y%m%d%H%M')}",
            "site_id": "SITE-HB-001",
            "device_id": "ESS-001",
            "device_type": "energy_storage",
            "action": "set_power",
            "parameters": {
                "target_power": target_power,
                "mode": action,
                "duration_minutes": 60
            },
            "issued_by": "auto_dispatch",
            "timestamp": datetime.utcnow().isoformat() + "Z"
        }

        iot.publish(
            topic="windpower/site/SITE-HB-001/ess/ESS-001/control",
            payload=json.dumps(command)
        )

    return {"action": action, "target_power": target_power}
```

---

## 9. 数据模拟器（测试用）

用于在没有真实设备时，通过 MQTT Test Client 或脚本模拟数据。

```python
#!/usr/bin/env python3
"""
windpower-simulator.py — 场站数据模拟器
在 IoT Core MQTT Test Client 中测试，或本地运行连接 IoT Core
"""
import json
import random
import time
from datetime import datetime, timezone

SITE_ID = "SITE-HB-001"


def gen_turbine_data(device_id):
    wind_speed = round(random.uniform(3, 15), 1)
    # 简化功率曲线：cut-in 3m/s, rated 12m/s at 2000kW
    if wind_speed < 3:
        power = 0
    elif wind_speed < 12:
        power = round(2000 * ((wind_speed - 3) / 9) ** 3, 1)
    else:
        power = 2000.0

    return {
        "site_id": SITE_ID,
        "device_id": device_id,
        "device_type": "wind_turbine",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "location": json.dumps({"latitude": 41.8057 + random.uniform(-0.01, 0.01),
                                "longitude": 123.4315 + random.uniform(-0.01, 0.01)}),
        "measurements": json.dumps({
            "wind_speed": wind_speed,
            "wind_direction": random.randint(0, 360),
            "rotor_speed": round(wind_speed * 1.5, 1),
            "active_power": power,
            "nacelle_temperature": round(random.uniform(30, 55), 1),
            "bearing_temperature": round(random.uniform(40, 70), 1),
            "blade_pitch_angle": round(random.uniform(0, 15), 1),
        }),
        "status": "running" if power > 0 else "standby",
        "alarm_code": None
    }


def gen_ess_data(device_id):
    soc = round(random.uniform(20, 90), 1)
    power = round(random.uniform(-100, 100), 1)
    status = "charging" if power > 0 else "discharging" if power < 0 else "idle"

    return {
        "site_id": SITE_ID,
        "device_id": device_id,
        "device_type": "energy_storage",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "location": json.dumps({"latitude": 41.8060, "longitude": 123.4320}),
        "measurements": json.dumps({
            "soc": soc,
            "soh": round(random.uniform(95, 100), 1),
            "voltage": round(random.uniform(700, 800), 1),
            "current": round(power / 0.75, 1),
            "active_power": power,
            "cell_max_temperature": round(random.uniform(25, 40), 1),
            "cell_min_temperature": round(random.uniform(20, 35), 1),
        }),
        "status": status,
        "alarm_code": None
    }


def gen_grid_data():
    return {
        "site_id": SITE_ID,
        "device_id": "GRID-001",
        "device_type": "grid_meter",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "measurements": json.dumps({
            "grid_frequency": round(50 + random.uniform(-0.05, 0.05), 3),
            "active_power_export": round(random.uniform(5000, 20000), 1),
            "power_factor": round(random.uniform(0.95, 1.0), 3),
            "daily_energy_export": round(random.uniform(50000, 200000), 1),
        }),
        "status": "connected"
    }


if __name__ == "__main__":
    # 生成样例数据用于 MQTT Test Client 手动发布
    print("=== 风机数据 (Topic: windpower/site/SITE-HB-001/turbine/WT-001/telemetry) ===")
    print(json.dumps(gen_turbine_data("WT-001"), indent=2, ensure_ascii=False))
    print()
    print("=== 储能数据 (Topic: windpower/site/SITE-HB-001/ess/ESS-001/telemetry) ===")
    print(json.dumps(gen_ess_data("ESS-001"), indent=2, ensure_ascii=False))
    print()
    print("=== 并网数据 (Topic: windpower/site/SITE-HB-001/grid/telemetry) ===")
    print(json.dumps(gen_grid_data(), indent=2, ensure_ascii=False))
```

---

## 10. 项目结构更新

```
greengrass-zone-deployment/
├── components/
│   ├── infrastructure/
│   │   ├── zone3-transfer-agent/          # 已有：组件传输
│   │   ├── zone1-deploy-agent/            # 已有：本地部署
│   │   ├── data-collector-agent/          # 新增：三区数据上行
│   │   │   ├── data-collector-agent-1.0.0.py
│   │   │   └── data-collector-agent-recipe-1.0.0.yaml
│   │   └── control-agent/                 # 新增：三区控制下发
│   │       ├── control-agent-1.0.0.py
│   │       └── control-agent-recipe-1.0.0.yaml
│   └── business/
│       ├── sensor-collector/              # 新增：一区传感器采集
│       │   ├── sensor-collector-1.0.0.py
│       │   └── sensor-collector-recipe-1.0.0.yaml
│       ├── component1/                    # 已有
│       ├── component2/                    # 已有
│       └── component3/                    # 已有
├── lambda/
│   ├── gg-sync/                           # 已有：状态镜像同步
│   ├── gg-status/                         # 已有：真实状态回传
│   ├── alarm-processor/                   # 新增：告警处理
│   │   ├── index.py
│   │   └── policy.json
│   └── ess-auto-dispatch/                 # 新增：储能自动调度
│       ├── index.py
│       └── policy.json
├── scripts/
│   └── windpower-simulator.py             # 新增：数据模拟器
└── docs/
    ├── cross-zone-component-sync-proposal.md   # 已有
    ├── realtime-data-pipeline-proposal.md       # 本文档
    └── genai-scenarios.md                       # 已有
```

---

## 11. 实施计划

| 阶段 | 内容 | 预计耗时 | 依赖 |
|------|------|---------|------|
| **Phase 1** | S3 Tables + Kinesis + Firehose + IoT Rules 云端管道 | 1 天 | AWS 账号权限 |
| **Phase 2** | DataCollectorAgent（三区）+ SensorCollector（一区）边缘组件 | 1-2 天 | Phase 1 |
| **Phase 3** | 数据模拟器验证端到端数据流 | 0.5 天 | Phase 1 |
| **Phase 4** | Athena 查询 + QuickSight 仪表盘 | 1 天 | Phase 1 数据到达 |
| **Phase 5** | ControlAgent + 告警 Lambda + 自动调度 | 1-2 天 | Phase 2 |
| **Phase 6** | 真实设备对接（Modbus/IEC104） | 2-3 天 | 现场设备就绪 |

### 关键里程碑

1. **数据到达 S3 Tables** — 模拟器数据通过 MQTT → Kinesis → Firehose → S3 Tables 全链路打通
2. **QuickSight 仪表盘上线** — 场站总览、风机监控、储能监控三个仪表盘可用
3. **控制指令闭环** — 云端下发控制 → 边缘执行 → 状态回报
4. **真实设备数据** — 一区 Modbus/IEC104 采集 → 三区上行 → 云端分析

---

## 12. 注意事项

### 12.1 中国区（cn-north-1）适配

- ARN 前缀使用 `arn:aws-cn` 而非 `arn:aws`
- S3 Tables 需确认中国区可用性（如不可用，降级为普通 S3 + Glue Iceberg 表）
- QuickSight 中国区功能可能有差异，需提前验证

### 12.2 跨安全区数据传输

- 一区数据通过 `/tmp/data-outbox/` → SSH/SCP → 三区，复用现有 SSH 通道
- 控制指令反向：三区 → SSH → 一区 `/tmp/control-inbox/`
- 数据量大时考虑压缩（gzip）传输

### 12.3 数据量估算

| 数据源 | 采集频率 | 单条大小 | 日数据量（10台设备） |
|--------|---------|---------|-------------------|
| 风机遥测 | 5s | ~500B | ~86 MB |
| 储能遥测 | 5s | ~400B | ~69 MB |
| 并网数据 | 10s | ~300B | ~2.6 MB |
| **合计** | | | **~160 MB/天** |

Kinesis 1 shard 可处理 1MB/s，当前数据量远低于上限。

### 12.4 成本估算（月度）

| 服务 | 用量 | 月费用（估算） |
|------|------|--------------|
| IoT Core 消息 | ~50M 条 | ~¥50 |
| Kinesis Data Streams | 3 shards | ~¥300 |
| Data Firehose | ~5 GB | ~¥20 |
| S3 Tables | ~5 GB 存储 | ~¥5 |
| Athena | ~10 GB 扫描 | ~¥50 |
| QuickSight | 1 用户 | ~¥150 |
| Lambda | ~100K 调用 | ~¥0 |
| **合计** | | **~¥575/月** |
