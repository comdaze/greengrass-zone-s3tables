# 新能源场站实时数据管道方案

## 1. 背景与目标

### 1.1 现状

当前项目已实现：

1. **组件部署管道**：Greengrass 跨安全区（一区/三区）的组件自动部署和状态同步
2. **实时数据管道**（已验证）：边缘模拟数据 → Zone1 WindpowerSimulator → outbox → Zone3 DataCollectorAgent → MQTT → IoT Core → Lambda (PyIceberg) → S3 Tables → Athena 查询，端到端链路已打通
3. **状态同步增强**：Zone3TransferAgent 定期采集 Zone1 真实组件清单，通过 MQTT 回报到云端 Thing Shadow，实现全量库存同步

### 1.2 目标

构建端到端的实时数据管道：

```
风机/储能/电网传感器
    ↓ Modbus/IEC104/OPC-UA
边缘网关（Greengrass 采集组件）
    ↓ MQTT
AWS IoT Core
    ↓ IoT Rule
Lambda（PyIceberg 写入 Iceberg 格式）
    ↓
S3 Tables（Apache Iceberg 高性能分析存储）
    ↓
Athena（SQL 查询）+ QuickSight（可视化仪表盘）
```

> **架构说明**：cn-north-1 不支持 Firehose Iceberg 目标，因此使用 IoT Rule → Lambda → S3 Tables 架构，通过 PyIceberg REST catalog 直接写入 Iceberg 表。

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
│ (OTA 远程升级)       │            │ → Lambda (PyIceberg)         │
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
│  ┌──────────┐   ┌──────────────┐   ┌──────────────┐                    │
│  │ IoT Core │──→│   Lambda     │──→│  S3 Tables   │                    │
│  │          │   │  (PyIceberg) │   │  (Iceberg)   │                    │
│  │ MQTT路由  │   │ IoT消息→     │   │ 高性能分析    │                    │
│  │ 规则引擎  │   │ Iceberg写入  │   │ 存储         │                    │
│  └────┬─────┘   └──────────────┘   └──────┬───────┘                    │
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
    ──IoT Rule──→ Lambda (PyIceberg)
    → S3 Tables (Iceberg)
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

> **已废弃**：原计划使用 Firehose + Kinesis 架构，但 cn-north-1 不支持 Firehose Iceberg 目标。已改用 IoT Rule → Lambda (PyIceberg) 架构，见 Step 4。以下 Firehose 角色**无需创建**。

<details>
<summary>（已废弃）Firehose IAM 角色配置</summary>

```bash
# Firehose 角色（已废弃，使用 Lambda 角色替代）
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

</details>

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

> **已废弃**：Firehose 角色不再使用，改用 Lambda 角色（见 Step 4）。以下授权**无需执行**。

<details>
<summary>（已废弃）Firehose Lake Formation 授权</summary>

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

</details>

### 5.4 Step 4：创建 Lambda 函数写入 S3 Tables

> **架构变更**：由于 cn-north-1 不支持 Firehose Iceberg 目标（`Firehose with Iceberg as destination is not available in the current region`），改用 **IoT Rule → Lambda → S3 Tables (PyIceberg)** 架构，去掉 Kinesis Data Streams 和 Data Firehose。

#### 5.4.1 创建 Lambda Layer（PyIceberg + PyArrow）

```bash
# 下载 Linux x86_64 wheels
mkdir -p /tmp/lambda-layer/python
pip install --platform manylinux2014_x86_64 --only-binary=:all: --implementation cp \
  --python-version 3.12 --target /tmp/lambda-layer/python \
  "pyiceberg[s3tables,pyarrow]"

# 清理不需要的文件
find /tmp/lambda-layer/python -name "*.pyc" -delete
find /tmp/lambda-layer/python -name "__pycache__" -type d -exec rm -rf {} +
find /tmp/lambda-layer/python -name "*.dist-info" -type d -exec rm -rf {} +

# 打包（~66MB zip, ~228MB 解压）
cd /tmp/lambda-layer && zip -r9 layer-pyiceberg.zip python

# 上传到 S3（超过 50MB 不能直接上传）
aws s3 cp layer-pyiceberg.zip s3://{ERROR_BUCKET}/lambda-layers/layer-pyiceberg.zip

# 发布 Layer
aws lambda publish-layer-version --region cn-north-1 \
  --layer-name pyiceberg-s3tables \
  --description "PyIceberg + PyArrow for S3 Tables Iceberg writes" \
  --compatible-runtimes python3.12 \
  --compatible-architectures x86_64 \
  --content S3Bucket={ERROR_BUCKET},S3Key=lambda-layers/layer-pyiceberg.zip
```

#### 5.4.2 创建 Lambda 执行角色

```bash
aws iam create-role --region cn-north-1 \
  --role-name role_lambda_s3tables_writer \
  --assume-role-policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Principal": {"Service": "lambda.amazonaws.com"},
      "Action": "sts:AssumeRole"
    }]
  }'

aws iam put-role-policy \
  --role-name role_lambda_s3tables_writer \
  --policy-name S3TablesWriterPolicy \
  --policy-document '{
    "Version": "2012-10-17",
    "Statement": [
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
        "Action": ["glue:GetTable", "glue:GetDatabase", "glue:UpdateTable",
                   "glue:GetCatalog", "glue:GetDatabases"],
        "Resource": [
          "arn:aws-cn:glue:cn-north-1:{ACCOUNT_ID}:catalog",
          "arn:aws-cn:glue:cn-north-1:{ACCOUNT_ID}:catalog/s3tablescatalog/*",
          "arn:aws-cn:glue:cn-north-1:{ACCOUNT_ID}:catalog/s3tablescatalog",
          "arn:aws-cn:glue:cn-north-1:{ACCOUNT_ID}:database/*",
          "arn:aws-cn:glue:cn-north-1:{ACCOUNT_ID}:table/*/*"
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
        "Resource": "arn:aws-cn:logs:cn-north-1:{ACCOUNT_ID}:*"
      }
    ]
  }'
```

授权 Lake Formation：

```bash
# 授权数据库
aws lakeformation grant-permissions --region cn-north-1 \
  --principal DataLakePrincipalIdentifier=arn:aws-cn:iam::{ACCOUNT_ID}:role/role_lambda_s3tables_writer \
  --permissions ALL \
  --resource '{
    "Database": {
      "CatalogId": "{ACCOUNT_ID}:s3tablescatalog/windpower-data",
      "Name": "telemetry"
    }
  }'

# 授权各表
for TABLE in turbine_telemetry ess_telemetry grid_telemetry; do
  aws lakeformation grant-permissions --region cn-north-1 \
    --principal DataLakePrincipalIdentifier=arn:aws-cn:iam::{ACCOUNT_ID}:role/role_lambda_s3tables_writer \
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

#### 5.4.3 部署 Lambda 函数

Lambda 函数代码见 `lambda/s3tables-writer/index.py`，核心逻辑：
- 通过 PyIceberg REST catalog 连接 S3 Tables
- 根据 `device_type` 字段路由到对应 Iceberg 表
- 将 IoT 消息转为 Arrow Table 后 append 到 Iceberg 表

```bash
cd lambda/s3tables-writer && zip -j /tmp/s3tables-writer.zip index.py

aws lambda create-function --region cn-north-1 \
  --function-name s3tables-writer \
  --runtime python3.12 \
  --architectures x86_64 \
  --handler index.handler \
  --role arn:aws-cn:iam::{ACCOUNT_ID}:role/role_lambda_s3tables_writer \
  --zip-file fileb:///tmp/s3tables-writer.zip \
  --layers "arn:aws-cn:lambda:cn-north-1:{ACCOUNT_ID}:layer:pyiceberg-s3tables:1" \
  --timeout 30 \
  --memory-size 256 \
  --environment "Variables={TABLE_BUCKET_ARN=arn:aws-cn:s3tables:cn-north-1:{ACCOUNT_ID}:bucket/windpower-data,NAMESPACE=telemetry}"
```

### 5.5 Step 5：创建 IoT Core 规则

IoT Rule 直接调用 Lambda（不经过 Kinesis），Lambda 根据 `device_type` 自动路由到对应 S3 Tables 表。

```bash
# 添加 Lambda 调用权限
for RULE in rule_turbine_to_s3tables rule_ess_to_s3tables rule_grid_to_s3tables; do
  aws lambda add-permission --region cn-north-1 \
    --function-name s3tables-writer \
    --statement-id "$RULE" \
    --action lambda:InvokeFunction \
    --principal iot.amazonaws.com \
    --source-arn "arn:aws-cn:iot:cn-north-1:{ACCOUNT_ID}:rule/$RULE"
done

# 风机遥测 → Lambda → S3 Tables
aws iot create-topic-rule --region cn-north-1 \
  --rule-name rule_turbine_to_s3tables \
  --topic-rule-payload '{
    "sql": "SELECT * FROM '\''windpower/site/+/turbine/+/telemetry'\''",
    "actions": [{
      "lambda": {
        "functionArn": "arn:aws-cn:lambda:cn-north-1:{ACCOUNT_ID}:function:s3tables-writer"
      }
    }],
    "ruleDisabled": false
  }'

# 储能遥测 → Lambda → S3 Tables
aws iot create-topic-rule --region cn-north-1 \
  --rule-name rule_ess_to_s3tables \
  --topic-rule-payload '{
    "sql": "SELECT * FROM '\''windpower/site/+/ess/+/telemetry'\''",
    "actions": [{
      "lambda": {
        "functionArn": "arn:aws-cn:lambda:cn-north-1:{ACCOUNT_ID}:function:s3tables-writer"
      }
    }],
    "ruleDisabled": false
  }'

# 并网数据 → Lambda → S3 Tables
aws iot create-topic-rule --region cn-north-1 \
  --rule-name rule_grid_to_s3tables \
  --topic-rule-payload '{
    "sql": "SELECT * FROM '\''windpower/site/+/grid/telemetry'\''",
    "actions": [{
      "lambda": {
        "functionArn": "arn:aws-cn:lambda:cn-north-1:{ACCOUNT_ID}:function:s3tables-writer"
      }
    }],
    "ruleDisabled": false
  }'
```

---

## 6. 边缘组件实现

### 6.1 一区：SensorCollector 组件（待真实设备对接）

> **当前状态**：SensorCollector 设计用于对接真实 Modbus/IEC104 设备。在真实设备就绪前，使用 **WindpowerSimulator v1.2.0**（见 6.5）作为替代，输出模拟数据到 `/tmp/data-outbox/`。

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

### 6.2 三区：DataCollectorAgent 组件（当前版本 v1.3.0）

从一区读取数据，预处理后通过 MQTT 发布到 IoT Core。

> **版本历史**：
> - v1.0.0：初版，每次 `publish_mqtt()` 新建 IPC 连接
> - v1.1.0：增加 zone-aware（`GG_ZONE` 环境变量），非 gateway 模式 idle
> - v1.2.0 → v1.3.0：修复 IPC 连接泄漏——改用 **IPC 单例模式**（`get_ipc()`），错误时自动重连

#### 6.2.1 代码：data-collector-agent-1.2.0.py（部署为 v1.3.0 组件）

代码见 `components/infrastructure/data-collector-agent/data-collector-agent-1.2.0.py`

**关键改进**：

```python
# IPC 单例模式（修复每次 publish 新建连接导致资源耗尽）
_ipc_client = None

def get_ipc():
    global _ipc_client
    if _ipc_client is None:
        try:
            from awsiot.greengrasscoreipc import connect
            _ipc_client = connect()
        except Exception as e:
            print(f"{LOG} IPC connect failed: {e}", flush=True)
    return _ipc_client

def publish_mqtt(topic, payload):
    try:
        from awsiot.greengrasscoreipc.model import PublishToIoTCoreRequest, QOS
        ipc = get_ipc()
        if not ipc:
            return False
        request = PublishToIoTCoreRequest(
            topic_name=topic, qos=QOS.AT_LEAST_ONCE,
            payload=payload.encode("utf-8")
        )
        ipc.new_publish_to_iot_core().activate(request).result(timeout=5)
        return True
    except Exception as e:
        print(f"{LOG} MQTT publish error: {e}", flush=True)
        global _ipc_client
        _ipc_client = None  # 错误时重置，下次自动重连
        return False

# Zone-aware：非 gateway 模式直接 idle
GG_ZONE = os.environ.get("GG_ZONE", "")
if GG_ZONE != "gateway":
    print(f"{LOG} Not gateway zone, idle", flush=True)
    while True:
        time.sleep(3600)
```

#### 6.2.2 Recipe 配置要点

```yaml
ComponentName: com.example.DataCollectorAgent
ComponentVersion: '1.3.0'
Manifests:
  - Lifecycle:
      Setenv:
        GG_ZONE: "{configuration:/ggZone}"
      Run: python3 -u {artifacts:path}/data-collector-agent-1.2.0.py
```

部署时通过 `configurationUpdate.merge` 设置 `ggZone`：
- Zone3（gateway）：`{"ggZone": "gateway"}` → 正常轮询一区 outbox
- Zone1（edge）：`{"ggZone": "edge"}` → idle 不运行

### 6.3 三区：ControlAgent 组件（当前版本 v1.2.0）

订阅云端控制指令，通过 SSH 转发到一区执行。

> **版本历史**：
> - v1.0.0：初版
> - v1.1.0：增加 zone-aware（`GG_ZONE` 环境变量）
> - v1.2.0：参数化 `GG_ZONE` 配置，非 gateway 模式 idle

代码见 `components/infrastructure/control-agent/`。与 DataCollectorAgent 相同的 zone-aware 模式，只在 Zone3（gateway）上运行。

#### 6.3.1 Recipe 配置要点

```yaml
ComponentName: com.example.ControlAgent
ComponentVersion: '1.2.0'
Manifests:
  - Lifecycle:
      Setenv:
        GG_ZONE: "{configuration:/ggZone}"
      Run: python3 -u {artifacts:path}/control-agent-1.2.0.py
```

### 6.4 Zone3TransferAgent 增强（当前版本 v1.4.0）

> **新增功能**：全量库存同步（Full Inventory Sync）

除了原有的组件传输（Zone3 → Zone1）和部署状态回传功能外，v1.4.0 新增：

- 每 60 秒 SSH 到 Zone1 执行 `greengrass-cli component list`，解析真实组件清单
- 通过 MQTT 发布 `fullInventory: true` 消息到 `greengrass/inner-zone/deploy-status`
- 云端 `gg-zone-status` Lambda 收到后**替换整个 Shadow components**（删除已移除的组件）
- IPC 单例模式 + 错误自动重连（与 DataCollectorAgent 相同修复）

代码见 `components/infrastructure/zone3-transfer-agent/zone3-transfer-agent-1.4.0.py`

### 6.5 WindpowerSimulator 边缘组件（当前版本 v1.2.0）

> **说明**：在真实设备对接之前，使用 WindpowerSimulator 作为 Greengrass 组件运行在 Zone1，模拟风机/储能/电网数据输出到 `/tmp/data-outbox/`，替代 SensorCollector 的角色。

WindpowerSimulator 同时部署到 Zone1 和 Zone3，通过 `GG_ZONE` 区分行为：
- Zone1（edge）：生成模拟数据 → `/tmp/data-outbox/*.jsonl`
- Zone3（gateway）：idle 不运行

代码见 `components/business/windpower-simulator/`


---

## 7. 云端分析与可视化

### 7.0 Athena 准备工作（已完成）

```bash
# 创建 Athena 查询结果 S3 存储桶
aws s3 mb s3://aws-athena-query-results-<ACCOUNT_ID>-cn-north-1 --region cn-north-1

# 配置 Athena Workgroup 输出位置
aws athena update-work-group --work-group primary --region cn-north-1 \
  --configuration-updates '{
    "ResultConfigurationUpdates": {
      "OutputLocation": "s3://aws-athena-query-results-<ACCOUNT_ID>-cn-north-1/"
    }
  }'

# 授权 IAM 用户访问 S3 Tables（Lake Formation）
for TABLE in turbine_telemetry ess_telemetry grid_telemetry; do
  aws lakeformation grant-permissions --region cn-north-1 \
    --principal '{"DataLakePrincipalIdentifier":"arn:aws-cn:iam::<ACCOUNT_ID>:user/<IAM_USER>"}' \
    --permissions SELECT DESCRIBE \
    --resource "{\"Table\":{\"CatalogId\":\"<ACCOUNT_ID>:s3tablescatalog/windpower-data\",\"DatabaseName\":\"telemetry\",\"Name\":\"$TABLE\"}}"
done
```

> **注意**：Athena 查询 S3 Tables 需要 Lake Formation 权限，不仅仅是 IAM 权限。必须通过 `lakeformation grant-permissions` 授权。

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

### 8.1 告警 Lambda（已部署）

#### 8.1.1 部署步骤

```bash
# 1. 创建 SNS Topic
aws sns create-topic --name windpower-alarms --region cn-north-1
# → arn:aws-cn:sns:cn-north-1:<ACCOUNT_ID>:windpower-alarms

# 2. 创建 IAM Role
aws iam create-role --role-name role_lambda_alarm_processor \
  --assume-role-policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Principal": {"Service": "lambda.amazonaws.com"},
      "Action": "sts:AssumeRole"
    }]
  }'

aws iam put-role-policy --role-name role_lambda_alarm_processor \
  --policy-name policy_alarm_processor \
  --policy-document '{
    "Version": "2012-10-17",
    "Statement": [
      {"Effect": "Allow", "Action": "sns:Publish",
       "Resource": "arn:aws-cn:sns:cn-north-1:<ACCOUNT_ID>:windpower-alarms"},
      {"Effect": "Allow", "Action": ["logs:CreateLogGroup","logs:CreateLogStream","logs:PutLogEvents"],
       "Resource": "arn:aws-cn:logs:cn-north-1:<ACCOUNT_ID>:*"}
    ]
  }'

# 3. 部署 Lambda（代码见 lambda/alarm-processor/index.py）
cd lambda/alarm-processor && zip -j /tmp/alarm-processor.zip index.py
aws lambda create-function \
  --function-name alarm-processor \
  --runtime python3.12 \
  --handler index.lambda_handler \
  --role arn:aws-cn:iam::<ACCOUNT_ID>:role/role_lambda_alarm_processor \
  --zip-file fileb:///tmp/alarm-processor.zip \
  --timeout 30 --memory-size 128 --region cn-north-1

# 4. 授权 IoT 调用 Lambda + 创建 IoT Rule
aws lambda add-permission --function-name alarm-processor \
  --statement-id iot-rule-invoke --action lambda:InvokeFunction \
  --principal iot.amazonaws.com \
  --source-arn "arn:aws-cn:iot:cn-north-1:<ACCOUNT_ID>:rule/rule_alarm_processor"

aws iot create-topic-rule --rule-name rule_alarm_processor \
  --topic-rule-payload '{
    "sql": "SELECT * FROM '\''windpower/site/+/+/+/telemetry'\''",
    "actions": [{"lambda": {"functionArn": "arn:aws-cn:lambda:cn-north-1:<ACCOUNT_ID>:function:alarm-processor"}}],
    "ruleDisabled": false
  }'
```

#### 8.1.2 代码逻辑

代码见 `lambda/alarm-processor/index.py`，主要逻辑：
- 从 IoT 消息中提取 measurements 字段
- 对比告警规则（轴承温度>80°C、机舱温度>65°C、电池温度>45°C、SOC<5%）
- 触发告警时发送 SNS 通知

### 8.2 自动储能调度 Lambda（已部署）

#### 8.2.1 部署步骤

```bash
# 1. 创建 IAM Role
aws iam create-role --role-name role_lambda_ess_dispatch \
  --assume-role-policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Principal": {"Service": "lambda.amazonaws.com"},
      "Action": "sts:AssumeRole"
    }]
  }'

aws iam put-role-policy --role-name role_lambda_ess_dispatch \
  --policy-name policy_ess_dispatch \
  --policy-document '{
    "Version": "2012-10-17",
    "Statement": [
      {"Effect": "Allow", "Action": "iot:Publish",
       "Resource": "arn:aws-cn:iot:cn-north-1:<ACCOUNT_ID>:topic/windpower/site/*/ess/*/control"},
      {"Effect": "Allow", "Action": ["logs:CreateLogGroup","logs:CreateLogStream","logs:PutLogEvents"],
       "Resource": "arn:aws-cn:logs:cn-north-1:<ACCOUNT_ID>:*"}
    ]
  }'

# 2. 部署 Lambda（代码见 lambda/ess-auto-dispatch/index.py）
cd lambda/ess-auto-dispatch && zip -j /tmp/ess-auto-dispatch.zip index.py
aws lambda create-function \
  --function-name ess-auto-dispatch \
  --runtime python3.12 \
  --handler index.lambda_handler \
  --role arn:aws-cn:iam::<ACCOUNT_ID>:role/role_lambda_ess_dispatch \
  --zip-file fileb:///tmp/ess-auto-dispatch.zip \
  --timeout 30 --memory-size 128 --region cn-north-1

# 3. 创建 EventBridge 定时规则（每 15 分钟）
aws events put-rule --name rule_ess_auto_dispatch \
  --schedule-expression "rate(15 minutes)" --state ENABLED

aws lambda add-permission --function-name ess-auto-dispatch \
  --statement-id eventbridge-invoke --action lambda:InvokeFunction \
  --principal events.amazonaws.com \
  --source-arn "arn:aws-cn:events:cn-north-1:<ACCOUNT_ID>:rule/rule_ess_auto_dispatch"

aws events put-targets --rule rule_ess_auto_dispatch \
  --targets '[{"Id":"ess-auto-dispatch-target","Arn":"arn:aws-cn:lambda:cn-north-1:<ACCOUNT_ID>:function:ess-auto-dispatch"}]'
```

#### 8.2.2 代码逻辑

代码见 `lambda/ess-auto-dispatch/index.py`，主要逻辑：
- EventBridge 每 15 分钟触发
- 根据北京时间判断峰谷电时段（00-07 谷电充电，10-12/18-21 峰电放电）
- 通过 IoT Core MQTT 下发充放电指令

---

## 9. 数据模拟器（已验证）

数据模拟器有两种形态：

1. **云端脚本** `scripts/windpower-simulator.py` — 直接通过 AWS SDK 发布 MQTT 到 IoT Core（绕过边缘）
2. **边缘组件** `com.example.WindpowerSimulator v1.2.0` — 运行在 Zone1 Greengrass Core 上，输出数据到 `/tmp/data-outbox/*.jsonl`，由 Zone3 DataCollectorAgent 读取上行

**端到端验证使用边缘组件模式（方式 2）**，数据流：Zone1 模拟 → outbox → Zone3 SSH 读取 → MQTT → IoT Core → Lambda → S3 Tables

以下为云端脚本模式的用法：

### 9.1 使用方法

```bash
# 模式 1：打印样例数据（用于 MQTT Test Client 手动发布）
python3 scripts/windpower-simulator.py

# 模式 2：持续发布到 IoT Core（每 5 秒一批）
python3 scripts/windpower-simulator.py --publish

# 指定 region
python3 scripts/windpower-simulator.py --publish cn-north-1

# 模式 3：后台持续运行（适合长时间压测或演示）
AWS_PROFILE=bjs nohup python3 scripts/windpower-simulator.py --publish &
```

### 9.2 前置条件

```bash
# IAM 用户需要 IoT publish 权限
aws iam put-user-policy --user-name <IAM_USER> \
  --policy-name policy_iot_publish_simulator \
  --policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Action": ["iot:Publish", "iot:Connect"],
      "Resource": "*"
    }]
  }'
```

### 9.3 数据流向

```
simulator → IoT Core MQTT → IoT Rules (3条 telemetry 规则)
                                ├→ s3tables-writer Lambda → S3 Tables (Iceberg)
                                └→ alarm-processor Lambda → SNS (告警通知)
```

每批发送 5 条消息：3 台风机 (WT-001/002/003) + 1 台储能 (ESS-001) + 1 个并网点 (GRID-001)

### 9.4 模拟器代码概要

代码见 `scripts/windpower-simulator.py`，生成 3 种设备的遥测数据：
- **wind_turbine**: 风速、功率（简化功率曲线）、温度、转速
- **energy_storage**: SOC、充放电功率、电压电流、电池温度
- **grid_meter**: 电网频率、有功功率、功率因数、日发电量

---

## 10. 项目结构更新

```
greengrass-zone-deployment/
├── components/
│   ├── infrastructure/
│   │   ├── zone3-transfer-agent/          # 组件传输 + 全量库存同步
│   │   │   ├── zone3-transfer-agent-1.2.0.py
│   │   │   ├── zone3-transfer-agent-1.3.0.py
│   │   │   └── zone3-transfer-agent-1.4.0.py  # 当前版本
│   │   ├── zone1-deploy-agent/            # 本地部署
│   │   │   ├── zone1-deploy-agent-1.3.0.py
│   │   │   ├── zone1-deploy-agent-1.4.0.py
│   │   │   └── zone1-deploy-agent-1.5.0.py  # 当前版本
│   │   ├── data-collector-agent/          # 三区数据上行（IPC 单例 + zone-aware）
│   │   │   └── data-collector-agent-1.2.0.py  # 部署为 v1.3.0 组件
│   │   └── control-agent/                 # 三区控制下发（zone-aware）
│   └── business/
│       ├── windpower-simulator/           # 风储电网数据模拟（Greengrass 组件）
│       ├── sensor-collector/              # 一区传感器采集（真实设备对接用）
│       └── ping-test/                     # 网络连通性测试
├── lambda/
│   ├── s3tables-writer/                   # IoT → S3 Tables 写入（PyIceberg）
│   │   ├── index.py
│   │   └── build-layer.sh
│   ├── alarm-processor/                   # 告警处理 → SNS
│   │   └── index.py
│   └── ess-auto-dispatch/                 # 储能自动调度（EventBridge 触发）
│       └── index.py
├── scripts/
│   └── windpower-simulator.py             # 云端数据模拟器（直接 MQTT 发布）
└── docs/
    ├── cross-zone-component-sync-proposal.md
    ├── realtime-data-pipeline-proposal.md       # 本文档
    └── genai-scenarios.md
```

---

## 11. 实施计划

| 阶段 | 内容 | 状态 | 备注 |
|------|------|------|------|
| **Phase 1** | S3 Tables + Lambda (PyIceberg) + IoT Rules 云端管道 | ✅ 已完成 | |
| **Phase 2** | DataCollectorAgent v1.3.0 + WindpowerSimulator v1.2.0 边缘组件 | ✅ 已完成 | Zone1/Zone3 均部署成功 |
| **Phase 3** | 边缘端到端数据流验证 | ✅ 已完成 | Zone1 模拟 → Zone3 上行 → IoT Core → S3 Tables |
| **Phase 4** | Athena 查询验证 + QuickSight 仪表盘 | ⏳ Athena 已验证, QuickSight 待配 | |
| **Phase 5** | 告警 Lambda + 自动调度 Lambda | ✅ 已完成 | |
| **Phase 6** | Zone1 全量库存同步 + Shadow 状态准确化 | ✅ 已完成 | Zone3TransferAgent v1.4.0 |
| **Phase 7** | 真实设备对接（Modbus/IEC104） | 待开始 | 现场设备就绪后启动 |

### 关键里程碑

1. ~~**数据到达 S3 Tables**~~ ✅ — 模拟器数据通过 MQTT → IoT Rule → Lambda (PyIceberg) → S3 Tables 全链路打通
2. ~~**边缘端到端数据流**~~ ✅ — Zone1 WindpowerSimulator → outbox → Zone3 DataCollectorAgent → IoT Core → S3 Tables
3. ~~**Zone1 状态准确同步**~~ ✅ — Zone3TransferAgent 每 60s 采集 Zone1 组件清单 → MQTT → Lambda → Thing Shadow 全量替换
4. **QuickSight 仪表盘上线** — 场站总览、风机监控、储能监控三个仪表盘可用
5. **控制指令闭环** — 云端下发控制 → 边缘执行 → 状态回报
6. **真实设备数据** — 一区 Modbus/IEC104 采集 → 三区上行 → 云端分析

### 踩坑记录

| 问题 | 原因 | 解决方案 |
|------|------|---------|
| DataCollectorAgent 运行 ~20 分钟后数据中断 | 每次 `publish_mqtt()` 调用 `connect()` 新建 IPC 连接，导致资源耗尽 | v1.3.0 改用 IPC 单例模式 `get_ipc()`，错误时重置自动重连 |
| Zone3 部署 OOM（unable to create native thread） | t3.large 8GB 内存下运行过多组件（含 3 个 BROKEN 状态组件） | 移除不必要的测试组件，精简部署 |
| Zone1Core Shadow 残留旧组件条目 | Lambda 只合并新状态，不删除已移除组件 | Zone3TransferAgent v1.4.0 全量库存 + Lambda `fullInventory` 模式替换整个 Shadow |
| TestSensor 在 Zone3 持续运行 | 来自本地部署历史，非当前 thing group 部署 | 创建一次性 Cleanup 组件通过 `greengrass-cli deployment create --remove` 清除 |
| cn-north-1 不支持 Firehose Iceberg 目标 | 区域服务限制 | 改用 IoT Rule → Lambda (PyIceberg) → S3 Tables 架构 |

---

## 12. 注意事项

### 12.1 中国区（cn-north-1）适配

- ARN 前缀使用 `arn:aws-cn` 而非 `arn:aws`
- ✅ S3 Tables 已确认 cn-north-1 可用，通过 PyIceberg REST catalog 写入正常
- ❌ Firehose Iceberg 目标在 cn-north-1 不可用，已改用 Lambda 架构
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

Lambda 单次调用处理 1 条消息，并发上限可按需调整。

### 12.4 成本估算（月度）

| 服务 | 用量 | 月费用（估算） |
|------|------|--------------|
| IoT Core 消息 | ~50M 条 | ~¥50 |
| Lambda (s3tables-writer) | ~50M 调用, 平均 3s | ~¥200 |
| Lambda (alarm-processor) | ~50M 调用, 平均 0.5s | ~¥30 |
| Lambda (ess-auto-dispatch) | ~3K 调用/月 | ~¥0 |
| S3 Tables | ~5 GB 存储 | ~¥5 |
| Athena | ~10 GB 扫描 | ~¥50 |
| QuickSight | 1 用户 | ~¥150 |
| SNS (告警通知) | ~1K 条 | ~¥0 |
| **合计** | | **~¥485/月** |

> **成本优势**：使用 Lambda 替代 Kinesis + Firehose，每月节省约 ¥320（无 shard 固定成本），按量付费更适合低流量场景。
