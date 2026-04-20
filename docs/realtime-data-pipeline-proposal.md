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

### 7.0 Athena 准备工作（已完成）

```bash
# 创建 Athena 查询结果 S3 存储桶
aws s3 mb s3://aws-athena-query-results-456370280007-cn-north-1 --region cn-north-1

# 配置 Athena Workgroup 输出位置
aws athena update-work-group --work-group primary --region cn-north-1 \
  --configuration-updates '{
    "ResultConfigurationUpdates": {
      "OutputLocation": "s3://aws-athena-query-results-456370280007-cn-north-1/"
    }
  }'

# 授权 IAM 用户访问 S3 Tables（Lake Formation）
for TABLE in turbine_telemetry ess_telemetry grid_telemetry; do
  aws lakeformation grant-permissions --region cn-north-1 \
    --principal '{"DataLakePrincipalIdentifier":"arn:aws-cn:iam::456370280007:user/sean-bjs"}' \
    --permissions SELECT DESCRIBE \
    --resource "{\"Table\":{\"CatalogId\":\"456370280007:s3tablescatalog/windpower-data\",\"DatabaseName\":\"telemetry\",\"Name\":\"$TABLE\"}}"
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
# → arn:aws-cn:sns:cn-north-1:456370280007:windpower-alarms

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
       "Resource": "arn:aws-cn:sns:cn-north-1:456370280007:windpower-alarms"},
      {"Effect": "Allow", "Action": ["logs:CreateLogGroup","logs:CreateLogStream","logs:PutLogEvents"],
       "Resource": "arn:aws-cn:logs:cn-north-1:456370280007:*"}
    ]
  }'

# 3. 部署 Lambda（代码见 lambda/alarm-processor/index.py）
cd lambda/alarm-processor && zip -j /tmp/alarm-processor.zip index.py
aws lambda create-function \
  --function-name alarm-processor \
  --runtime python3.12 \
  --handler index.lambda_handler \
  --role arn:aws-cn:iam::456370280007:role/role_lambda_alarm_processor \
  --zip-file fileb:///tmp/alarm-processor.zip \
  --timeout 30 --memory-size 128 --region cn-north-1

# 4. 授权 IoT 调用 Lambda + 创建 IoT Rule
aws lambda add-permission --function-name alarm-processor \
  --statement-id iot-rule-invoke --action lambda:InvokeFunction \
  --principal iot.amazonaws.com \
  --source-arn "arn:aws-cn:iot:cn-north-1:456370280007:rule/rule_alarm_processor"

aws iot create-topic-rule --rule-name rule_alarm_processor \
  --topic-rule-payload '{
    "sql": "SELECT * FROM '\''windpower/site/+/+/+/telemetry'\''",
    "actions": [{"lambda": {"functionArn": "arn:aws-cn:lambda:cn-north-1:456370280007:function:alarm-processor"}}],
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
       "Resource": "arn:aws-cn:iot:cn-north-1:456370280007:topic/windpower/site/*/ess/*/control"},
      {"Effect": "Allow", "Action": ["logs:CreateLogGroup","logs:CreateLogStream","logs:PutLogEvents"],
       "Resource": "arn:aws-cn:logs:cn-north-1:456370280007:*"}
    ]
  }'

# 2. 部署 Lambda（代码见 lambda/ess-auto-dispatch/index.py）
cd lambda/ess-auto-dispatch && zip -j /tmp/ess-auto-dispatch.zip index.py
aws lambda create-function \
  --function-name ess-auto-dispatch \
  --runtime python3.12 \
  --handler index.lambda_handler \
  --role arn:aws-cn:iam::456370280007:role/role_lambda_ess_dispatch \
  --zip-file fileb:///tmp/ess-auto-dispatch.zip \
  --timeout 30 --memory-size 128 --region cn-north-1

# 3. 创建 EventBridge 定时规则（每 15 分钟）
aws events put-rule --name rule_ess_auto_dispatch \
  --schedule-expression "rate(15 minutes)" --state ENABLED

aws lambda add-permission --function-name ess-auto-dispatch \
  --statement-id eventbridge-invoke --action lambda:InvokeFunction \
  --principal events.amazonaws.com \
  --source-arn "arn:aws-cn:events:cn-north-1:456370280007:rule/rule_ess_auto_dispatch"

aws events put-targets --rule rule_ess_auto_dispatch \
  --targets '[{"Id":"ess-auto-dispatch-target","Arn":"arn:aws-cn:lambda:cn-north-1:456370280007:function:ess-auto-dispatch"}]'
```

#### 8.2.2 代码逻辑

代码见 `lambda/ess-auto-dispatch/index.py`，主要逻辑：
- EventBridge 每 15 分钟触发
- 根据北京时间判断峰谷电时段（00-07 谷电充电，10-12/18-21 峰电放电）
- 通过 IoT Core MQTT 下发充放电指令

---

## 9. 数据模拟器（已验证）

代码见 `scripts/windpower-simulator.py`，支持两种模式：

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
aws iam put-user-policy --user-name sean-bjs \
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
│   ├── s3tables-writer/                   # 新增：IoT → S3 Tables 写入
│   │   ├── index.py
│   │   └── build-layer.sh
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

| 阶段 | 内容 | 状态 | 依赖 |
|------|------|------|------|
| **Phase 1** | S3 Tables + Lambda (PyIceberg) + IoT Rules 云端管道 | ✅ 已完成 | AWS 账号权限 |
| **Phase 2** | DataCollectorAgent（三区）+ SensorCollector（一区）边缘组件 | 待开始 | Phase 1 |
| **Phase 3** | 数据模拟器验证端到端数据流 | ✅ 已完成 | Phase 1 |
| **Phase 4** | Athena 查询验证 + QuickSight 仪表盘 | ⏳ Athena 已验证, QuickSight 待配 | Phase 1 数据到达 |
| **Phase 5** | 告警 Lambda + 自动调度 Lambda | ✅ 已完成 | Phase 1 |
| **Phase 6** | 真实设备对接（Modbus/IEC104） | 待开始 | 现场设备就绪 |

### 关键里程碑

1. **数据到达 S3 Tables** — 模拟器数据通过 MQTT → IoT Rule → Lambda (PyIceberg) → S3 Tables 全链路打通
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
