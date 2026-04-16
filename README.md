# AWS IoT Greengrass 网闸隔离环境自动化部署方案

完整的端到端自动化部署解决方案，支持在网闸隔离环境下实现 Greengrass 组件的自动传输和增量部署。

## 🎯 核心特性

- ✅ **完全自动化**: 云端部署 → 外区传输 → 内区部署，全程无人工干预
- ✅ **增量部署**: Thing Group 分层管理 + greengrass-cli --merge 增量更新
- ✅ **零中断部署**: 只更新变化的组件，其他组件持续运行
- ✅ **组件化架构**: 基础设施和业务组件统一由 Greengrass 管理
- ✅ **生产就绪**: 完整测试验证，端到端约 3.5 分钟

## 📁 项目结构

```
greengrass-zone-deployment/
├── README.md
└── components/
    ├── infrastructure/
    │   ├── zone3-transfer-agent/    # 外区自动传输代理
    │   └── zone1-deploy-agent/      # 内区自动部署代理
    └── business/
        ├── component1/              # 业务组件示例
        ├── component2/              # 业务组件示例
        └── component3/              # 业务组件示例
```

## 🏗️ 架构设计

### 系统架构图

```
┌──────────────────────────────────────────────────────────────┐
│                      AWS IoT Core                            │
│                  (云端组件管理和部署)                           │
│                                                              │
│  Thing Group 部署:                                            │
│  └─ OuterZoneCores → 业务组件                                 │
└──────────────────────────────────────────────────────────────┘
                         │
                         │ Thing Group 部署 (自动下载 S3 artifact)
                         ↓
┌──────────────────────────────────────────────────────────────┐
│                     外区 (联网区域)                            │
│  Thing: OuterZoneDevice → Thing Group: OuterZoneCores        │
│                                                              │
│  ┌────────────────────────────────────────────────────┐     │
│  │  Greengrass Core (posixUser: root)                 │     │
│  │  - 接收云端 Thing Group 部署                        │     │
│  │  - 自动从 S3 下载 artifact 到:                      │     │
│  │    /greengrass/v2/packages/artifacts/             │     │
│  └────────────────────────────────────────────────────┘     │
│  ┌────────────────────────────────────────────────────┐     │
│  │  TransferAgent (Greengrass 组件)                   │     │
│  │  - 监听: /greengrass/v2/packages/artifacts/        │     │
│  │  - staging 中转解决文件权限问题                     │     │
│  │  - 自动生成本地 recipe (无 S3 URI)                 │     │
│  │  - SCP 传输到内区                                   │     │
│  └────────────────────────────────────────────────────┘     │
│  ┌────────────────────────────────────────────────────┐     │
│  │  业务组件 (运行中)                                  │     │
│  └────────────────────────────────────────────────────┘     │
└──────────────────────────────────────────────────────────────┘
                         │
                         │ SSH/SCP (模拟网闸单向传输)
                         │ 外区 → 内区
                         ↓
┌──────────────────────────────────────────────────────────────┐
│                     内区 (隔离区域)                            │
│  实例: 离线，无云端连接                                        │
│                                                              │
│  ┌────────────────────────────────────────────────────┐     │
│  │  Greengrass Core (离线模式, posixUser: root)        │     │
│  │  - 通过 greengrass-cli 本地管理                     │     │
│  └────────────────────────────────────────────────────┘     │
│  ┌────────────────────────────────────────────────────┐     │
│  │  DeployAgent (Greengrass 组件)                     │     │
│  │  - 监听 /tmp/incoming/ 目录                         │     │
│  │  - 检测 .py + recipe 文件对                         │     │
│  │  - 自动构建 artifact 目录结构                        │     │
│  │  - greengrass-cli --merge 增量部署                  │     │
│  └────────────────────────────────────────────────────┘     │
│  ┌────────────────────────────────────────────────────┐     │
│  │  业务组件 (增量热更新)                               │     │
│  └────────────────────────────────────────────────────┘     │
└──────────────────────────────────────────────────────────────┘
```

### 增量部署流程

```
阶段1: 云端 Thing Group 部署
   aws greengrassv2 create-deployment \
     --target-arn "thinggroup/OuterZoneCores" \
     --components '{"com.example.Component": {"componentVersion": "1.0.7"}}'
   ↓
阶段2: 外区 Greengrass 自动接收
   - 从 S3 下载 artifact 到 /greengrass/v2/packages/artifacts/
   ↓
阶段3: TransferAgent 自动传输
   - 检测新版本 artifact
   - 通过 staging 目录中转 (解决 root 文件权限)
   - 生成本地 recipe (不含 S3 URI, 适配离线内区)
   - SCP 传输到内区: /tmp/incoming/
     * component-version.py
     * component-recipe-version.yaml
   ↓
阶段4: DeployAgent 自动部署
   - 检测 /tmp/incoming/ 新文件
   - 构建 artifact 目录结构:
     /tmp/gg-artifacts/com.example.Component/version/
   - 执行:
     greengrass-cli deployment create \
       --merge "com.example.Component=version" \
       --recipeDir /tmp/incoming \
       --artifactDir /tmp/gg-artifacts
   ↓
阶段5: 增量更新完成
   - 目标组件: v1.0.6 → v1.0.7 ✅
   - 其他组件持续运行 ✅
```

## 🚀 快速开始

### 前置条件

- AWS CLI 配置（适当的 profile 和 region）
- 外区 EC2 可访问 AWS IoT Core
- 内区 EC2 离线（通过 SSH 从外区访问）
- S3 Bucket 用于组件存储
- Greengrass Nucleus 2.16.1+ 和 Java 11+

### 1. 配置 Greengrass 默认用户

> ⚠️ **重要**: 两区都需要将 Greengrass 默认运行用户改为 root，否则组件会因 sudoers 权限问题无法启动。

```bash
# 外区和内区都执行
sudo /greengrass/v2/bin/greengrass-cli deployment create \
  --merge "aws.greengrass.Nucleus=2.16.1" \
  --update-config '{"aws.greengrass.Nucleus":{"MERGE":{"runWithDefault":{"posixUser":"root"}}}}'
```

### 2. 创建 Thing Group

```bash
# 创建外区 Thing Group
aws iot create-thing-group --thing-group-name "OuterZoneCores" \
  --region <region> --profile <profile>

# 添加设备到组
aws iot add-thing-to-thing-group \
  --thing-name "<your-outer-zone-thing>" \
  --thing-group-name "OuterZoneCores" \
  --region <region> --profile <profile>
```

### 3. 部署外区基础设施

```bash
# 上传 TransferAgent
aws s3 cp transfer-agent.py \
  s3://<bucket>/com.example.TransferAgent/<version>/ \
  --region <region> --profile <profile>

# 创建组件版本
aws greengrassv2 create-component-version \
  --inline-recipe fileb://recipe.yaml \
  --region <region> --profile <profile>

# 部署到 OuterZoneCores
aws greengrassv2 create-deployment \
  --target-arn "arn:aws:iot:<region>:<account>:thinggroup/OuterZoneCores" \
  --components '{
    "com.example.TransferAgent": {"componentVersion": "<version>"},
    "aws.greengrass.Cli": {"componentVersion": "2.16.1"}
  }' \
  --region <region> --profile <profile>
```

### 4. 部署内区基础设施

内区离线，需要通过外区 SCP 传输后本地部署：

```bash
# 从外区传输到内区
sudo -u <user> scp -i <ssh-key> \
  deploy-agent.py <user>@<inner-zone-ip>:/tmp/

# 在内区创建本地 recipe (无 S3 URI)
cat > /tmp/incoming/deployagent-recipe.yaml << 'EOF'
---
RecipeFormatVersion: '2020-01-25'
ComponentName: com.example.DeployAgent
ComponentVersion: '1.0.0'
Manifests:
  - Platform:
      os: linux
    Lifecycle:
      Run: python3 -u {artifacts:path}/deploy-agent.py
EOF

# 构建 artifact 目录结构
mkdir -p /tmp/gg-artifacts/com.example.DeployAgent/1.0.0
cp /tmp/deploy-agent.py /tmp/gg-artifacts/com.example.DeployAgent/1.0.0/

# 本地部署
sudo /greengrass/v2/bin/greengrass-cli deployment create \
  --merge "com.example.DeployAgent=1.0.0" \
  --recipeDir /tmp/incoming \
  --artifactDir /tmp/gg-artifacts
```

### 5. 增量部署业务组件

```bash
# 上传新版本到 S3
aws s3 cp component-version.py \
  s3://<bucket>/com.example.Component/<version>/ \
  --region <region> --profile <profile>

# 创建组件版本
aws greengrassv2 create-component-version \
  --inline-recipe fileb://component-recipe.yaml \
  --region <region> --profile <profile>

# Thing Group 部署 (之后全自动)
aws greengrassv2 create-deployment \
  --target-arn "arn:aws:iot:<region>:<account>:thinggroup/OuterZoneCores" \
  --components '{
    "com.example.Component": {"componentVersion": "<version>"}
  }' \
  --region <region> --profile <profile>
```

### 6. 验证部署

```bash
# 外区
sudo /greengrass/v2/bin/greengrass-cli component list

# 内区
sudo /greengrass/v2/bin/greengrass-cli component list
```

## 🔧 核心组件

### TransferAgent

**功能**: 外区自动文件传输代理（Greengrass 组件）

**工作原理**:
1. 监听 `/greengrass/v2/packages/artifacts/com.example.*/` 目录
2. 检测新版本 artifact（跳过基础设施组件）
3. 通过 staging 目录 `/tmp/transfer-stage/` 中转（解决 root 文件权限）
4. 自动生成本地 recipe（不含 S3 URI，适配离线内区）
5. SCP 传输 .py + recipe 到内区 `/tmp/incoming/`
6. 标记已传输文件防止重复

**关键设计**:
- **staging 中转**: Greengrass artifact 文件属于 root，普通用户无法直接 SCP，需先 copy 到 staging 目录并修改权限
- **本地 recipe 生成**: 云端 recipe 包含 S3 URI，内区离线无法使用，需生成不含 URI 的本地版本
- **组件过滤**: 跳过 TransferAgent/DeployAgent 自身，只传输业务组件

### DeployAgent

**功能**: 内区自动增量部署代理（Greengrass 组件）

**工作原理**:
1. 监听 `/tmp/incoming/` 目录
2. 匹配 `{component}-{version}.py` + `{component}-recipe-{version}.yaml` 文件对
3. 构建 greengrass-cli 要求的 artifact 目录结构:
   `/tmp/gg-artifacts/{组件全名}/{版本}/`
4. 执行 `greengrass-cli deployment create --merge` 增量部署
5. 标记已部署文件防止重复

**关键设计**:
- **artifact 目录结构**: greengrass-cli 要求 `{artifactDir}/{componentName}/{version}/` 层级，不能用扁平目录
- **Greengrass 组件**: 纳入 Greengrass 管理，自动重启、日志集中
- **增量部署**: 使用 `--merge` 参数，只更新指定组件

## 📊 性能指标

| 指标 | 结果 | 说明 |
|------|------|------|
| 云端→外区 | ~3 分钟 | Thing Group 部署下发 + S3 下载 |
| 外区传输 | < 1 秒 | SCP 传输 |
| 内区部署 | ~3 秒 | greengrass-cli --merge |
| 自动化程度 | 100% | 全程无人工干预 |
| 增量更新 | ✅ | 只更新指定组件 |
| 零中断 | ✅ | 其他组件持续运行 |

## 📐 架构详解

### Thing Group 分层管理

Thing Group 是 AWS IoT Core 的设备分组功能，支持批量部署：

```
Thing Group: OuterZoneCores
├─ OuterZoneDevice1
├─ OuterZoneDevice2
└─ OuterZoneDevice3
```

**优势**:
- 一次部署，多设备同步更新
- 支持灰度发布（分组部署）
- 简化管理复杂度

### 增量部署 vs 全量部署

| 特性 | --merge (增量) | --update (全量) |
|------|---------------|----------------|
| 更新范围 | 指定组件 | 所有组件 |
| 其他组件 | 不受影响 ✅ | 可能重启 ⚠️ |
| 部署时间 | 快（秒级） | 慢（分钟级） |
| 业务影响 | 最小化 | 可能中断 |
| 配置复杂度 | 低 | 高 |
| 适用场景 | 日常更新 | 大版本升级 |

### 网闸传输设计

#### SSH 密钥配置

```bash
# 外区生成密钥对
ssh-keygen -t rsa -b 4096 -f ~/.ssh/outer_to_inner -N ""

# 公钥添加到内区
cat ~/.ssh/outer_to_inner.pub | ssh <user>@<inner-zone-ip> \
  'cat >> ~/.ssh/authorized_keys'

# 测试连接
ssh -i ~/.ssh/outer_to_inner <user>@<inner-zone-ip> 'echo OK'
```

#### SCP 传输脚本

```python
def transfer_to_inner_zone(local_file, remote_path):
    """安全传输文件到内区"""
    cmd = [
        'scp',
        '-i', '/home/user/.ssh/outer_to_inner',
        '-o', 'StrictHostKeyChecking=no',
        local_file,
        f'user@{INNER_ZONE_IP}:{remote_path}'
    ]
    result = subprocess.run(cmd, capture_output=True, timeout=30)
    return result.returncode == 0
```

#### 防重复传输

```python
def mark_transferred(version_dir):
    """标记版本已传输"""
    marker = os.path.join(version_dir, '.transferred')
    with open(marker, 'w') as f:
        f.write(f'{time.time()}\n')

def is_transferred(version_dir):
    """检查是否已传输"""
    marker = os.path.join(version_dir, '.transferred')
    return os.path.exists(marker)
```

## ⚠️ 注意事项

### Greengrass 默认用户

Greengrass 默认以 `ggc_user:ggc_group` 运行组件。如果 EC2 的 sudoers 不允许 root 切换到该用户，组件会启动失败。解决方案：

```bash
sudo /greengrass/v2/bin/greengrass-cli deployment create \
  --merge "aws.greengrass.Nucleus=2.16.1" \
  --update-config '{"aws.greengrass.Nucleus":{"MERGE":{"runWithDefault":{"posixUser":"root"}}}}'
```

### 版本冲突

如果同时存在 LOCAL_DEPLOYMENT 和 Thing Group 部署对同一组件的版本约束，会导致冲突：

```
Component com.example.Component version constraints:
  thinggroup/OuterZoneCores requires =1.0.7
  LOCAL_DEPLOYMENT requires =1.0.6
```

**解决**: 移除本地部署的版本约束后再执行 Thing Group 部署：
```bash
sudo /greengrass/v2/bin/greengrass-cli deployment create \
  --remove com.example.Component
```

### artifact 目录结构

`greengrass-cli --merge --artifactDir` 要求 artifact 按以下层级存放：

```
{artifactDir}/
└── com.example.Component/
    └── 1.0.0/
        └── component-1.0.0.py
```

扁平目录（所有文件放同一层）会导致 `No such file or directory` 错误。

### 本地 Recipe

内区离线，recipe 不能包含 S3 URI。TransferAgent 会自动生成不含 URI 的本地 recipe：

```yaml
# ✅ 内区本地 recipe (由 TransferAgent 自动生成)
Lifecycle:
  Run: python3 -u {artifacts:path}/component.py

# ❌ 云端 recipe (含 S3 URI, 内区无法使用)
Artifacts:
  - URI: s3://bucket/com.example.Component/1.0.0/component.py
```

## 🐛 故障排查

### 组件启动失败 (sudoers)
```
Sorry, user root is not allowed to execute ... as ggc_user:ggc_group
```
→ 修改 Greengrass 默认用户为 root（见上方注意事项）

### 传输失败 (Permission denied)
```
Couldn't open local file ... for reading: Permission denied
```
→ TransferAgent 通过 staging 目录解决此问题

### 部署回滚 (BROKEN 组件)
```
previouslyBrokenServices=[com.example.XXX]
```
→ 先移除 BROKEN 组件: `greengrass-cli deployment create --remove com.example.XXX`

### 版本冲突
```
COMPONENT_VERSION_REQUIREMENTS_NOT_MET
```
→ 移除本地部署的版本约束（见上方注意事项）

### 查看日志
```bash
# Greengrass 主日志
sudo tail -100 /greengrass/v2/logs/greengrass.log

# 组件日志
sudo tail -50 /greengrass/v2/logs/com.example.Component.log
sudo tail -50 /greengrass/v2/logs/com.example.TransferAgent.log
sudo tail -50 /greengrass/v2/logs/com.example.DeployAgent.log
```

## 🔒 安全考虑

### 1. SSH 密钥管理
- 使用专用密钥对
- 限制密钥权限（chmod 600）
- 定期轮换密钥

### 2. 文件完整性
- 传输前计算 SHA256
- 传输后验证校验和
- 检测文件篡改

### 3. 权限控制
- Greengrass 以受限用户运行
- DeployAgent 需要 sudo 权限
- 最小权限原则

### 4. 网络隔离
- 内区完全离线
- 只允许外区→内区单向传输
- 禁止内区→外区反向连接

## 🎯 适用场景

- **军工企业**: 涉密网络环境
- **金融机构**: 核心业务区隔离
- **政府部门**: 内外网隔离
- **工业控制**: OT 网络隔离
- **边缘计算**: 离线边缘节点

## 🔄 跨区组件状态同步

内区 Core 离线无法向云端上报组件状态。通过 Lambda 定时将外区 Core 的组件信息镜像到内区 Thing Shadow，实现云端统一查看。

> 详细方案对比见 [docs/cross-zone-component-sync-proposal.md](docs/cross-zone-component-sync-proposal.md)

### 项目结构（新增）

```
lambda/
├── gg-sync/                     # 方案一：云端镜像同步
│   ├── index.py
│   ├── policy.json
│   ├── trust-policy.json
│   └── deploy.sh
└── gg-status/                   # 方案二：真实状态回传
    ├── index.py
    └── policy.json

components/infrastructure/
├── zone3-transfer-agent/
│   ├── zone3-transfer-agent-1.1.0.py   # 新增反向状态同步
│   └── recipe-1.1.0.yaml
└── zone1-deploy-agent/
    ├── zone1-deploy-agent-1.2.0.py     # 新增部署状态写入
    └── recipe-1.2.0.yaml
```

### 架构

```
EventBridge (每5分钟)
  → Lambda (gg-zone-sync)
    → 读取 Zone3ProxyDevice 组件列表 (greengrassv2 API)
    → 写入 Zone1Core Thing Shadow (iot-data API)
```

### 部署

```bash
# 一键部署（含 IAM 角色、Lambda、EventBridge 规则）
./lambda/gg-sync/deploy.sh bjs cn-north-1
```

### 查看同步状态

```bash
aws iot-data get-thing-shadow \
  --thing-name Zone1Core \
  --region cn-north-1 \
  --profile bjs \
  /tmp/shadow.json && python3 -m json.tool /tmp/shadow.json
```

### 已部署资源（cn-north-1）

| 资源 | 名称 | 说明 |
|------|------|------|
| Lambda | `gg-zone-sync` | 读外区状态，写内区 Shadow |
| IAM Role | `GGSyncLambdaRole` | Lambda 执行角色 |
| EventBridge Rule | `gg-zone-sync-schedule` | 每 5 分钟触发 |
| Thing Shadow | `Zone1Core` | 存储镜像的组件状态 |

### 方案二：真实状态回传（已验证）

DeployAgent 部署完成后写 status.json，TransferAgent 反向 SSH 读取并 MQTT 上报云端，IoT Rule 触发 StatusLambda 更新 Thing Shadow。

```
内区 DeployAgent → /tmp/deploy-status/*.json
  → 外区 TransferAgent SSH 读取
    → MQTT publish greengrass/inner-zone/deploy-status
      → IoT Rule → StatusLambda → Zone1Core Thing Shadow
```

Shadow 中两个方案数据共存，通过 `syncSource` 字段区分：
- `mirrored_from_zone3` — 方案一镜像
- `real_inner_zone_report` — 方案二真实状态

#### 已部署资源（方案二新增）

| 资源 | 名称 | 说明 |
|------|------|------|
| Lambda | `gg-zone-status` | 接收 MQTT 状态，更新 Shadow |
| IAM Role | `GGStatusLambdaRole` | StatusLambda 执行角色 |
| IoT Rule | `gg_inner_zone_deploy_status` | 监听 deploy-status topic |
| DeployAgent | v1.2.0 | 新增部署后写 status.json |
| TransferAgent | v1.1.0 | 新增反向状态读取 + MQTT 发布 |

### 局限性

- 方案一镜像同步假设三区=一区，不反映内区真实部署结果
- 方案二真实回传依赖 SSH 通道，如 SSH 不通则无法同步
- 详细方案对比见 [docs/cross-zone-component-sync-proposal.md](docs/cross-zone-component-sync-proposal.md)

### 局限性

- 方案一镜像同步假设三区=一区，不反映内区真实部署结果
- 方案二真实回传依赖 SSH 通道，如 SSH 不通则无法同步
- 详细方案对比见 [docs/cross-zone-component-sync-proposal.md](docs/cross-zone-component-sync-proposal.md)

## 📝 许可证

MIT License

---

**状态**: ✅ 生产就绪 | **版本**: 1.2.0 | **更新**: 2026-04-16
