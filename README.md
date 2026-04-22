# AWS IoT Greengrass 网闸隔离环境自动化部署方案

在网闸隔离环境下实现 Greengrass 组件的自动传输、增量部署、跨区状态同步和数据入湖。

## 方案文档

- **[跨区组件状态同步方案](docs/cross-zone-component-sync-proposal.md)** — 组件传输、部署、状态回传全链路设计
- **[实时数据管道方案](docs/realtime-data-pipeline-proposal.md)** — IoT Rule → Lambda (PyIceberg) → S3 Tables (Iceberg) → Athena
- **[批量数据管道方案](docs/batch-data-pipeline-proposal.md)** — S3UploaderAgent → S3 → SQS → Glue ETL → S3 Tables (Iceberg)

## 核心特性

- **全自动部署链路**：云端部署 → 三区传输 → 一区部署，全程无人工干预
- **Zone 过滤**：TransferAgent 自动识别 gateway/edge 组件，仅转发 edge 组件到一区
- **增量热更新**：greengrass-cli --merge 只更新目标组件，其他组件零中断
- **跨区状态可视化**：一区离线设备的组件状态可在云端 Thing Shadow 统一查看（含全量盘点）
- **双数据入湖管道**：实时（IoT Rule → Lambda PyIceberg → S3 Tables）+ 批量（S3 → Glue ETL → S3 Tables）
- **端到端约 3.5 分钟**，已在生产环境验证

## 项目结构

```
greengrass-zone-deployment/
├── components/
│   ├── infrastructure/
│   │   ├── zone3-transfer-agent/      # 三区：组件传输 + Zone过滤 + 反向状态读取 + 全量盘点
│   │   ├── zone1-deploy-agent/        # 一区：自动部署 + 状态写入
│   │   ├── data-collector-agent/      # 三区：数据上行（SSH读一区→MQTT→IoT Core）
│   │   ├── control-agent/             # 三区：控制下发（订阅IoT Core→SSH转发到一区）
│   │   └── s3-uploader-agent/         # 三区：批量数据上传（SSH读一区outbox→Parquet→S3）
│   └── business/
│       ├── sensor-collector/          # 一区：传感器采集（Modbus/IEC104→SQLite→outbox）
│       ├── windpower-simulator/       # 一区：风电场站数据模拟器
│       └── ping-test/                 # 测试组件
├── lambda/
│   ├── gg-sync/                       # 方案一：云端镜像同步 Lambda（备用）
│   ├── gg-status/                     # 方案二（已废弃）：v1.6.0 改为 IPC 直写 Shadow
│   ├── s3tables-writer/               # 实时管道：PyIceberg 写入 S3 Tables
│   ├── glue-batch-trigger/            # 批量管道：SQS → 触发 Glue ETL
│   ├── alarm-processor/               # 场站告警处理 Lambda
│   └── ess-auto-dispatch/             # 储能自动调度 Lambda
├── glue/
│   └── batch-etl/                     # Glue ETL：Parquet → S3 Tables (Iceberg)
├── scripts/
│   └── windpower-simulator.py         # 场站数据模拟器（本地/IoT Core 发布）
└── docs/
    ├── cross-zone-component-sync-proposal.md   # 跨区组件状态同步方案
    ├── realtime-data-pipeline-proposal.md       # 实时数据管道方案
    ├── batch-data-pipeline-proposal.md          # 批量数据管道方案
    └── genai-scenarios.md                       # GenAI 应用场景
```

## 架构

```
┌────────────────────────────────────────────────────────────────────────┐
│                            AWS 云端                                     │
│                                                                        │
│  IoT Core ──→ Thing Group 部署 ──→ 三区 Core                           │
│  IoT Core ←── MQTT 遥测数据 ←── 三区 DataCollectorAgent                │
│  IoT Core ──→ 控制指令 ──→ 三区 ControlAgent ──→ SSH ──→ 一区           │
│                                                                        │
│  ┌─ 实时管道（中国区不支持 Firehose Iceberg，改用 Lambda PyIceberg）─┐   │
│  │  IoT Rule → Lambda (PyIceberg) → S3 Tables (Iceberg)          │   │
│  └────────────────────────────────────────────────────────────────┘   │
│  ┌─ 批量管道 ──────────────────────────────────────────────────────┐   │
│  │  S3 (Parquet) → SQS → Lambda → Glue ETL → S3 Tables (Iceberg) │   │
│  └────────────────────────────────────────────────────────────────┘   │
│  Athena (SQL查询) ──→ QuickSight (仪表盘/地图)                         │
│                                                                        │
│  TransferAgent ──→ IPC 直写 Zone1Core Shadow（v1.6.0 无需云端 Lambda）  │
│  EventBridge ──→ SyncLambda ──→ Zone1Core Shadow（方案一备用）          │
│  IoT Rule ──→ AlarmLambda ──→ SNS 告警通知                             │
│  EventBridge ──→ ESSDispatchLambda ──→ 储能调度指令                     │
└────────────────────────────────────────────────────────────────────────┘
                        │
          Thing Group 部署 (自动下载 S3 artifact)
                        ↓
┌────────────────────────────────────────────────────────────────────────┐
│              三区 (联网, t3.large)                                       │
│                                                                        │
│  Greengrass Core (Zone3ProxyDevice)                                    │
│  ├── TransferAgent v1.6.0: 检测新组件 → Zone过滤 → SCP 到一区          │
│  │   ├── 正向: 仅转发 edge 组件（跳过 gateway-only）                    │
│  │   ├── 反向: SSH 读一区部署状态 → IPC 直写 Zone1Core Shadow           │
│  │   └── 盘点: 每 60s SSH greengrass-cli → 全量盘点直写 Shadow          │
│  ├── DataCollectorAgent: SSH 读一区数据 → MQTT 发布到 IoT Core          │
│  ├── S3UploaderAgent: SSH 读一区 outbox → Parquet → 上传 S3             │
│  ├── ControlAgent: 订阅 IoT Core 控制指令 → SSH 转发到一区              │
│  └── 业务组件 (运行中)                                                  │
└────────────────────────────────────────────────────────────────────────┘
                        │
              SSH/SCP 单向 (三区 → 一区)
                        ↓
┌────────────────────────────────────────────────────────────────────────┐
│              一区 (离线, t3.small)                                       │
│                                                                        │
│  Greengrass Core (Zone1Core)                                           │
│  ├── DeployAgent v1.5.0: 检测新文件 → greengrass-cli 部署              │
│  │   └── 部署后写 status.json 供三区读取                                │
│  ├── WindpowerSimulator: 模拟风机/储能/并网数据 → outbox                 │
│  └── 业务组件 (增量热更新)                                              │
└────────────────────────────────────────────────────────────────────────┘
```

### 组件 Zone 分区

| 组件 | 运行区域 | 说明 |
|------|---------|------|
| TransferAgent | 三区 (gateway) | 组件传输 + 状态回传，不转发到一区 |
| DataCollectorAgent | 三区 (gateway) | SSH 读一区数据，不转发到一区 |
| S3UploaderAgent | 三区 (gateway) | SSH 读一区 outbox 上传 S3，不转发到一区 |
| ControlAgent | 三区 (gateway) | 订阅 IoT Core 控制指令，SSH 转发到一区 |
| DeployAgent | 一区 (edge) | 由 TransferAgent 转发部署 |
| WindpowerSimulator | 一区 (edge) | 由 TransferAgent 转发部署 |
| SensorCollector | 一区 (edge) | 由 TransferAgent 转发部署 |

## 实际环境

| 角色 | Thing Name | EC2 | 私网 IP |
|------|-----------|-----|---------|
| 三区 | Zone3ProxyDevice | <ZONE3_INSTANCE_ID> (t3.large) | <ZONE3_PRIVATE_IP> |
| 一区 | Zone1Core | <ZONE1_INSTANCE_ID> (t3.small) | <ZONE1_PRIVATE_IP> |
| Thing Group | Zone3Cores | — | — |

## 快速开始

### 前置条件

- AWS CLI 已配置（profile `bjs` + region `cn-north-1`）
- 三区 EC2 可访问 AWS IoT Core，一区 EC2 离线
- 三区可 SSH 到一区（密钥 `/home/ec2-user/.ssh/zone3_to_zone1`）
- Greengrass Nucleus 2.16.1+，Java 11+
- 两区 Greengrass 默认用户需改为 root：

```bash
sudo /greengrass/v2/bin/greengrass-cli deployment create \
  --merge "aws.greengrass.Nucleus=2.16.1" \
  --update-config '{"aws.greengrass.Nucleus":{"MERGE":{"runWithDefault":{"posixUser":"root"}}}}'
```

### 部署业务组件（全自动）

```bash
# 上传 artifact 到 S3 + 创建组件版本 + Thing Group 部署
# 之后 TransferAgent → DeployAgent 全自动完成（仅 edge 组件会被转发到一区）
aws greengrassv2 create-deployment \
  --target-arn "arn:aws-cn:iot:cn-north-1:<ACCOUNT_ID>:thinggroup/Zone3Cores" \
  --components '{"com.example.Component1": {"componentVersion": "1.1.0"}}' \
  --region cn-north-1 --profile bjs
```

### 查看一区组件状态

```bash
aws iot-data get-thing-shadow \
  --thing-name Zone1Core \
  --region cn-north-1 --profile bjs \
  /tmp/shadow.json && python3 -m json.tool /tmp/shadow.json
```

### 查看数据管道

```bash
# S3 原始数据文件数量
aws s3 ls s3://windpower-raw-data-<ACCOUNT_ID>/raw/ --recursive --profile bjs --region cn-north-1 | wc -l

# 最新上传的文件
aws s3 ls s3://windpower-raw-data-<ACCOUNT_ID>/raw/ --recursive --profile bjs --region cn-north-1 | tail -5

# Glue ETL 最近运行状态
aws glue get-job-runs --job-name batch-etl-jsonl-to-iceberg --max-results 5 \
  --profile bjs --region cn-north-1 \
  --output table --query 'JobRuns[].{State:JobRunState,Started:StartedOn,Duration:ExecutionTime}'

# Athena 查询 S3 Tables (Iceberg) 数据量
# Catalog 格式: "s3tablescatalog/<bucket-name>".namespace.table
aws athena start-query-execution \
  --query-string "
    SELECT 'turbine' as tbl, count(*) as cnt FROM \"s3tablescatalog/windpower-batch-data\".telemetry.turbine_telemetry
    UNION ALL SELECT 'ess', count(*) FROM \"s3tablescatalog/windpower-batch-data\".telemetry.ess_telemetry
    UNION ALL SELECT 'grid', count(*) FROM \"s3tablescatalog/windpower-batch-data\".telemetry.grid_telemetry
  " --work-group primary --region cn-north-1 --profile bjs

# 获取 Athena 查询结果（替换 <query-id>）
aws athena get-query-results --query-execution-id <query-id> \
  --region cn-north-1 --profile bjs --output table \
  --query 'ResultSet.Rows[*].Data[*].VarCharValue'
```

## 已部署云端资源（cn-north-1）

### 状态同步

| 资源 | 名称 | 说明 |
|------|------|------|
| TransferAgent v1.6.0 | IPC 直写 Shadow | 部署状态 + 全量盘点直接写 `$aws/things/Zone1Core/shadow/update` |
| Lambda | `gg-zone-sync` | 方案一（备用）：镜像三区状态到一区 Shadow |
| EventBridge Rule | `gg-zone-sync-schedule` | 每 5 分钟触发 gg-zone-sync（备用） |
| ~~Lambda~~ | ~~`gg-zone-status`~~ | ~~方案二：已废弃，v1.6.0 不再需要~~ |
| ~~IoT Rule~~ | ~~`gg_inner_zone_deploy_status`~~ | ~~已废弃，v1.6.0 不再需要~~ |
| Thing Shadow | `Zone1Core` | 存储一区组件状态 |

### 数据管道

| 资源 | 名称 | 说明 |
|------|------|------|
| S3 Bucket | `windpower-raw-data-<ACCOUNT_ID>` | 批量管道：Parquet 原始数据（Hive 分区） |
| SQS Queue | S3 事件通知队列 | S3 PutObject → SQS → Lambda |
| Lambda | `glue-batch-trigger` | SQS 触发，启动 Glue ETL（含冷却时间） |
| Glue Job | `batch-etl-jsonl-to-iceberg` | Parquet → S3 Tables (Iceberg) |
| S3 Tables | turbine/ess/grid_telemetry | Iceberg 表，Athena 可查询 |
| IoT Rule | `rule_turbine/ess/grid_to_s3tables` | 实时管道：MQTT → Lambda（按设备类型 3 条规则） |
| Lambda | `s3tables-writer` | 实时管道：PyIceberg 写入 S3 Tables |

## 状态同步说明

TransferAgent v1.6.0 通过 Greengrass IPC 直接写入 Zone1Core Thing Shadow（`$aws/things/Zone1Core/shadow/update`），无需 IoT Rule 和 StatusLambda 中转。

Shadow 数据通过 `syncSource` 字段区分来源：

| syncSource | 含义 | 准确性 |
|-----------|------|--------|
| `mirrored_from_zone3` | 方案一（备用）：从三区镜像，推断一区状态 | 假设三区=一区 |
| `real_inner_zone_report` | TransferAgent v1.6.0 IPC 直写 | 反映一区真实部署结果 |

TransferAgent 支持部署事件状态（增量合并）和全量盘点（每 60s，含已删除组件清理）两种同步模式。

## 故障排查

| 现象 | 原因 | 解决 |
|------|------|------|
| 组件启动失败 `not allowed to execute as ggc_user` | Greengrass 默认用户权限 | 改默认用户为 root |
| SCP 传输 `Permission denied` | artifact 文件属于 root | TransferAgent 通过 staging 目录中转 |
| `COMPONENT_VERSION_REQUIREMENTS_NOT_MET` | 本地部署和 Thing Group 版本冲突 | `greengrass-cli --remove` 移除本地约束 |
| 同版本代码更新不生效 | Greengrass 缓存同版本 artifact | 必须升版本号 |
| 一区 `/tmp/incoming` 写入失败 | 目录权限不足 | `chmod 777 /tmp/incoming` |
| Gateway 组件出现在一区 | TransferAgent Zone 过滤未生效 | 检查 INFRA_SKIP 列表和 recipe ggZone 字段 |
| S3 上传失败 | TES 角色缺少 S3 权限 | 添加 S3UploaderPolicy 到 GreengrassV2TokenExchangeRole |

```bash
# 查看日志
sudo tail -100 /greengrass/v2/logs/greengrass.log
sudo tail -50 /greengrass/v2/logs/com.example.TransferAgent.log
sudo tail -50 /greengrass/v2/logs/com.example.DeployAgent.log
sudo tail -50 /greengrass/v2/logs/com.example.S3UploaderAgent.log
```

## 适用场景

军工涉密网络、金融核心业务区隔离、政府内外网隔离、工业 OT 网络隔离、离线边缘节点

## 许可证

MIT License
