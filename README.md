# AWS IoT Greengrass 网闸隔离环境自动化部署方案

在网闸隔离环境下实现 Greengrass 组件的自动传输、增量部署和跨区状态同步。

📄 **[跨区组件状态同步方案书](docs/cross-zone-component-sync-proposal.md)** — 详细设计文档，含架构图、实现代码、方案对比与验证记录

## 核心特性

- **全自动部署链路**：云端部署 → 三区传输 → 一区部署，全程无人工干预
- **增量热更新**：greengrass-cli --merge 只更新目标组件，其他组件零中断
- **跨区状态可视化**：一区离线设备的组件状态可在云端 Thing Shadow 统一查看
- **端到端约 3.5 分钟**，已在生产环境验证

## 项目结构

```
greengrass-zone-deployment/
├── components/
│   ├── infrastructure/
│   │   ├── zone3-transfer-agent/      # 三区：自动传输 + 反向状态读取
│   │   └── zone1-deploy-agent/        # 一区：自动部署 + 状态写入
│   └── business/
│       ├── component1/                # 业务组件示例
│       ├── component2/
│       └── component3/
├── lambda/
│   ├── gg-sync/                       # 方案一：云端镜像同步 Lambda
│   └── gg-status/                     # 方案二：真实状态回传 Lambda
└── docs/
    └── cross-zone-component-sync-proposal.md
```

## 架构

```
┌─────────────────────────────────────────────────────┐
│                    AWS 云端                           │
│                                                     │
│  IoT Core ──→ Thing Group 部署 ──→ 三区 Core        │
│                                                     │
│  EventBridge ──→ SyncLambda ──→ Zone1Core Shadow    │
│  IoT Rule ──→ StatusLambda ──→ Zone1Core Shadow     │
└─────────────────────────────────────────────────────┘
                        │
          Thing Group 部署 (自动下载 S3 artifact)
                        ↓
┌─────────────────────────────────────────────────────┐
│              三区 (联网)                              │
│                                                     │
│  Greengrass Core (Zone3ProxyDevice)                 │
│  ├── TransferAgent: 检测新组件 → SCP 到一区          │
│  │   └── 反向: SSH 读一区状态 → MQTT 上报云端        │
│  └── 业务组件 (运行中)                               │
└─────────────────────────────────────────────────────┘
                        │
              SSH/SCP 单向 (三区 → 一区)
                        ↓
┌─────────────────────────────────────────────────────┐
│              一区 (离线)                              │
│                                                     │
│  Greengrass Core (Zone1Core)                        │
│  ├── DeployAgent: 检测新文件 → greengrass-cli 部署   │
│  │   └── 部署后写 status.json 供三区读取             │
│  └── 业务组件 (增量热更新)                            │
└─────────────────────────────────────────────────────┘
```

## 实际环境

| 角色 | Thing Name | 私网 IP |
|------|-----------|---------|
| 三区 | Zone3ProxyDevice | 10.0.1.235 |
| 一区 | Zone1Core | 10.0.2.40 |
| Thing Group | Zone3Cores | — |

## 快速开始

### 前置条件

- AWS CLI 已配置（profile + region）
- 三区 EC2 可访问 AWS IoT Core，一区 EC2 离线
- 三区可 SSH 到一区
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
# 之后 TransferAgent → DeployAgent 全自动完成
aws greengrassv2 create-deployment \
  --target-arn "arn:aws-cn:iot:<region>:<account>:thinggroup/Zone3Cores" \
  --components '{"com.example.Component1": {"componentVersion": "1.1.0"}}' \
  --region cn-north-1 --profile bjs
```

### 部署状态同步 Lambda

```bash
# 一键部署（含 IAM 角色、Lambda、EventBridge 规则）
./lambda/gg-sync/deploy.sh bjs cn-north-1
```

### 查看一区组件状态

```bash
aws iot-data get-thing-shadow \
  --thing-name Zone1Core \
  --region cn-north-1 --profile bjs \
  /tmp/shadow.json && python3 -m json.tool /tmp/shadow.json
```

## 已部署云端资源（cn-north-1）

| 资源 | 名称 | 说明 |
|------|------|------|
| Lambda | `gg-zone-sync` | 方案一：镜像三区状态到一区 Shadow |
| Lambda | `gg-zone-status` | 方案二：接收真实状态，更新 Shadow |
| EventBridge Rule | `gg-zone-sync-schedule` | 每 5 分钟触发 gg-zone-sync |
| IoT Rule | `gg_inner_zone_deploy_status` | 监听 MQTT deploy-status topic |
| Thing Shadow | `Zone1Core` | 存储一区组件状态 |

## 状态同步说明

Shadow 中两套方案数据共存，通过 `syncSource` 字段区分：

| syncSource | 含义 | 准确性 |
|-----------|------|--------|
| `mirrored_from_zone3` | 方案一：从三区镜像，推断一区状态 | 假设三区=一区 |
| `real_inner_zone_report` | 方案二：一区真实上报 | 反映真实部署结果 |

方案二数据会覆盖方案一（同一组件以真实状态为准）。详细设计见 [方案文档](docs/cross-zone-component-sync-proposal.md)。

## 故障排查

| 现象 | 原因 | 解决 |
|------|------|------|
| 组件启动失败 `not allowed to execute as ggc_user` | Greengrass 默认用户权限 | 改默认用户为 root |
| SCP 传输 `Permission denied` | artifact 文件属于 root | TransferAgent 通过 staging 目录中转 |
| `COMPONENT_VERSION_REQUIREMENTS_NOT_MET` | 本地部署和 Thing Group 版本冲突 | `greengrass-cli --remove` 移除本地约束 |
| 同版本代码更新不生效 | Greengrass 缓存同版本 artifact | 必须升版本号 |
| 一区 `/tmp/incoming` 写入失败 | 目录权限不足 | `chmod 777 /tmp/incoming` |

```bash
# 查看日志
sudo tail -100 /greengrass/v2/logs/greengrass.log
sudo tail -50 /greengrass/v2/logs/com.example.TransferAgent.log
sudo tail -50 /greengrass/v2/logs/com.example.DeployAgent.log
```

## 适用场景

军工涉密网络、金融核心业务区隔离、政府内外网隔离、工业 OT 网络隔离、离线边缘节点

## 许可证

MIT License
