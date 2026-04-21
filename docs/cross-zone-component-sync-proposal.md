# Greengrass 跨区组件状态同步方案书

## 1. 背景与问题

### 1.1 现状

当前 Greengrass 网闸隔离部署方案实现了**单向部署链路**：

```
云端 → 三区→ 一区
```

- 云端通过 Thing Group 部署组件到三区 Core
- TransferAgent 自动将组件传输到一区
- DeployAgent 在一区本地增量部署

### 1.2 问题

**一区 Core 的组件状态在云端不可见。**

| 信息 | 云端可见性 | 说明 |
|------|-----------|------|
| 云端部署记录 | ✅ | IoT Core 部署历史 |
| 三区 Core 组件状态 | ✅ | Core 设备自动上报 |
| 一区 Core 组件状态 | ❌ | 一区离线，无法上报 |

运维人员无法在云端统一查看两区的组件部署状态，只能 SSH 到一区手动执行 `greengrass-cli component list` 确认。

### 1.3 目标

在云端实现一区 Core 的组件状态可视化，支持统一查看两区部署情况。

### 1.4 技术约束与设计原因

**核心约束**：Greengrass 的部署状态是**设备主动上报**的单向同步机制，云端无法直接修改设备的部署状态，也没有写入 Core 组件状态的 API。

```
云端 → 设备: 下发部署指令（deployment）
设备 → 设备: 本地执行部署
设备 → 云端: 上报部署结果/状态
```

这一设计基于以下考量：

| 考量 | 说明 |
|------|------|
| **网络不可靠** | IoT 设备经常离线或网络不稳定，若云端能直接改状态，会出现"云端显示成功、设备实际失败"的不一致 |
| **离线自治** | Greengrass 支持设备离线运行，断网期间设备可能自行完成部署、回滚、重启，这些变化只有设备自己知道 |
| **最终一致性** | 设备上报机制保证云端状态最终与设备一致，而非强制设备与云端一致，在分布式系统中更可靠 |
| **安全性** | 若云端能直接改设备状态，一旦云端被攻破，攻击者可伪造状态掩盖异常；设备主动上报使状态更难被篡改 |

> 这与 Kubernetes 中 kubelet 上报 Node 状态是同一设计哲学——控制平面下发期望状态（desired state），数据平面上报实际状态（reported state）。设备端是部署状态的唯一事实来源（source of truth）。

**叠加本方案的环境约束**：

- 一区 Core 完全离线，无法连接 IoT Core 自行上报
- 只允许三区 → 一区单向 SSH 访问

正因如此，我们需要设计额外的同步机制（方案一/方案二）来实现一区状态在云端的可视化。

### 1.5 实际环境

| 角色 | Thing Name | EC2 | 私网 IP |
|------|-----------|-----|---------|
| 三区 | Zone3ProxyDevice | t3.small | <ZONE3_PRIVATE_IP> |
| 一区 | Zone1Core | t3.small | <ZONE1_PRIVATE_IP> |
| Thing Group | Zone3Cores | 三区部署目标 | — |

---

## 2. 方案概览

| | 方案一：云端镜像同步 | 方案二：真实状态回传 |
|--|-------------------|-------------------|
| **原理** | 读三区状态，镜像写入一区 Thing Shadow | 一区 DeployAgent 写真实状态，经三区回传云端Thing Shadow |
| **数据来源** | 三区 Core（间接推断） | 一区 Core（真实状态） |
| **准确性** | 假设三区=一区，不反映一区故障 | 反映一区真实部署结果 |
| **复杂度** | 极低（1 个 Lambda） | 中等（改 2 个组件 + 1 个 Lambda） |
| **实现周期** | 0.5 天 | 1~2 天 |
| **适用阶段** | 早期测试、信任部署链路 | 生产环境、需要精确状态 |

---

## 3. 方案一：云端镜像同步

### 3.1 设计思路

既然三区和一区的组件最终一致，直接在云端用 Lambda 将三区 Core 的组件信息镜像到一区 Thing Shadow。

### 3.2 架构图

```
┌─────────────────────────────────────────────────────────────────┐
│                         AWS 云端                                 │
│                                                                 │
│  ┌──────────────┐    ┌──────────────────┐    ┌───────────────┐  │
│  │ EventBridge  │───→│  SyncLambda      │───→│ IoT Core      │  │
│  │ 定时规则     │    │                  │    │               │  │
│  │ (每5分钟)    │    │ 1.读三区Core状态  │    │ InnerZone     │  │
│  └──────────────┘    │ 2.写一区Shadow   │    │ Thing Shadow  │  │
│                      └──────────────────┘    └───────────────┘  │
│                             │                       ↑            │
│                             │ greengrassv2          │ iot-data   │
│                             │ list_installed_       │ update_    │
│                             │ components            │ thing_     │
│                             ↓                       │ shadow     │
│                      ┌──────────────────┐           │            │
│                      │ OuterZoneDevice  │───────────┘            │
│                      │ (三区Core状态)    │                        │
│                      └──────────────────┘                        │
└─────────────────────────────────────────────────────────────────┘
                              │
              Greengrass 自动上报组件状态
                              │
┌─────────────────────────────────────────────────────────────────┐
│                    三区（三区，联网）                              │
│  ┌────────────────────────────────────────┐                     │
│  │  Greengrass Core - OuterZoneDevice     │                     │
│  │  ├── TransferAgent                     │                     │
│  │  ├── com.example.Component1 v1.0.7     │                     │
│  │  └── com.example.Component2 v2.1.0     │                     │
│  └────────────────────────────────────────┘                     │
└─────────────────────────────────────────────────────────────────┘
                              │ SCP 传输
                              ↓
┌─────────────────────────────────────────────────────────────────┐
│                    一区（一区，离线）                              │
│  ┌────────────────────────────────────────┐                     │
│  │  Greengrass Core - InnerZoneDevice     │                     │
│  │  ├── DeployAgent                       │                     │
│  │  ├── com.example.Component1 v1.0.7     │  ← 状态不可见       │
│  │  └── com.example.Component2 v2.1.0     │                     │
│  └────────────────────────────────────────┘                     │
└─────────────────────────────────────────────────────────────────┘
```

### 3.3 实现代码

#### 3.3.1 Lambda 函数

```python
"""
SyncLambda: 将三区 Core 组件状态镜像到一区 Thing Shadow
"""
import json
import boto3
from datetime import datetime

OUTER_CORE_THING = "Zone3ProxyDevice"
INNER_CORE_THING = "Zone1Core"
# 过滤系统组件和基础设施组件
SKIP_PREFIXES = ("aws.greengrass", "com.example.Zone3TransferAgent", "com.example.Zone1DeployAgent")

gg = boto3.client("greengrassv2")
iot = boto3.client("iot-data")


def lambda_handler(event, context):
    # 1. 读取三区 Core 组件列表
    response = gg.list_installed_components(
        coreDeviceThingName=OUTER_CORE_THING
    )

    # 2. 提取业务组件信息
    components = {}
    for c in response.get("installedComponents", []):
        name = c["componentName"]
        if any(name.startswith(p) for p in SKIP_PREFIXES):
            continue
        components[name] = {
            "version": c["componentVersion"],
            "status": c.get("lifecycleState", "UNKNOWN"),
            "syncSource": "mirrored_from_outer_zone"
        }

    # 3. 写入一区 Thing Shadow
    payload = {
        "state": {
            "reported": {
                "components": components,
                "syncMethod": "cloud_mirror",
                "syncTime": datetime.utcnow().isoformat() + "Z",
                "note": "此状态镜像自三区Core，非一区真实上报"
            }
        }
    }

    iot.update_thing_shadow(
        thingName=INNER_CORE_THING,
        payload=json.dumps(payload)
    )

    return {
        "statusCode": 200,
        "synced_components": len(components),
        "components": components
    }
```

#### 3.3.2 EventBridge 定时规则（CDK）

```typescript
import * as cdk from 'aws-cdk-lib';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as events from 'aws-cdk-lib/aws-events';
import * as targets from 'aws-cdk-lib/aws-events-targets';
import * as iam from 'aws-cdk-lib/aws-iam';

// Lambda
const syncFn = new lambda.Function(this, 'GGSyncLambda', {
  runtime: lambda.Runtime.PYTHON_3_12,
  handler: 'index.lambda_handler',
  code: lambda.Code.fromAsset('lambda/gg-sync'),
  timeout: cdk.Duration.seconds(30),
});

// 权限
syncFn.addToRolePolicy(new iam.PolicyStatement({
  actions: ['greengrass:ListInstalledComponents'],
  resources: ['*'],
}));
syncFn.addToRolePolicy(new iam.PolicyStatement({
  actions: ['iot:UpdateThingShadow'],
  resources: [`arn:aws-cn:iot:*:*:thing/Zone1Core`],
}));

// 每5分钟触发
new events.Rule(this, 'SyncSchedule', {
  schedule: events.Schedule.rate(cdk.Duration.minutes(5)),
  targets: [new targets.LambdaFunction(syncFn)],
});
```

### 3.4 查询一区状态

```bash
# CLI 查询
aws iot-data get-thing-shadow \
  --thing-name Zone1Core \
  --region cn-north-1 \
  --output text | jq '.state.reported.components'

# 返回示例
{
  "com.example.Component1": {
    "version": "1.0.7",
    "status": "RUNNING",
    "syncSource": "mirrored_from_outer_zone"
  },
  "com.example.Component2": {
    "version": "2.1.0",
    "status": "RUNNING",
    "syncSource": "mirrored_from_outer_zone"
  }
}
```

### 3.5 局限性

- ❌ 不反映一区真实状态（一区部署失败时云端仍显示成功）
- ❌ 存在 3~5 分钟的状态延迟窗口
- ✅ 实现极简，零改动现有组件
- ✅ 成本几乎为零（Lambda 每月调用 ~8,640 次）

---

## 4. 方案二：真实状态回传

### 4.1 设计思路

从一区 DeployAgent 获取真实部署结果，经三区 TransferAgent 反向回传到云端，写入一区 Thing Shadow。

### 4.2 架构图

```
┌─────────────────────────────────────────────────────────────────┐
│                         AWS 云端                                 │
│                                                                 │
│  ┌──────────────────┐    ┌──────────────────┐                   │
│  │ IoT Rule         │───→│ StatusLambda     │                   │
│  │                  │    │                  │                   │
│  │ SELECT * FROM    │    │ 解析状态消息      │                   │
│  │ 'greengrass/     │    │ 写入 Thing Shadow │                   │
│  │  inner-zone/     │    └────────┬─────────┘                   │
│  │  deploy-status'  │             │                              │
│  └──────────────────┘             ↓                              │
│                           ┌───────────────┐                      │
│                           │ IoT Core      │                      │
│                           │ InnerZone     │                      │
│                           │ Thing Shadow  │                      │
│                           └───────────────┘                      │
│                                  ↑                               │
│                                  │ MQTT Publish                  │
│                                  │ 'greengrass/inner-zone/       │
│                                  │  deploy-status'               │
└──────────────────────────────────┼──────────────────────────────┘
                                   │
┌──────────────────────────────────┼──────────────────────────────┐
│              三区（三区，联网）    │                               │
│                                  │                               │
│  ┌────────────────────────────────────────────────────────┐     │
│  │  Greengrass Core - OuterZoneDevice                     │     │
│  │                                                        │     │
│  │  ┌──────────────────────────────────────────────┐      │     │
│  │  │  TransferAgent（已有）                        │      │     │
│  │  │  + 状态同步 + 全量盘点                        │      │     │
│  │  │                                              │      │     │
│  │  │  ┌─────────────────────────────────────┐     │      │     │
│  │  │  │ 正向: 检测新组件 → SCP到一区          │     │      │     │
│  │  │  └─────────────────────────────────────┘     │      │     │
│  │  │  ┌─────────────────────────────────────┐     │      │     │
│  │  │  │ 反向: SSH读部署状态 → MQTT上报云端    │     │      │     │
│  │  │  └─────────────────────────────────────┘     │      │     │
│  │  │  ┌─────────────────────────────────────┐     │      │     │
│  │  │  │ 盘点: greengrass-cli → 全量同步(60s) │     │      │     │
│  │  │  └─────────────────────────────────────┘     │      │     │
│  │  └──────────────────────────────────────────────┘      │     │
│  └────────────────────────────────────────────────────────┘     │
└──────────────────────────────────────────────────────────────────┘
                              │
                    SSH/SCP 双向通信
                    正向: 组件传输 (外→内)
                    反向: 状态读取 + 全量盘点 (外←内)
                              │
┌──────────────────────────────────────────────────────────────────┐
│                    一区（一区，离线）                              │
│                                                                  │
│  ┌────────────────────────────────────────────────────────┐     │
│  │  Greengrass Core - InnerZoneDevice                     │     │
│  │                                                        │     │
│  │  ┌──────────────────────────────────────────────┐      │     │
│  │  │  DeployAgent（已有）                          │      │     │
│  │  │  + 新增: 部署后写 status.json                 │      │     │
│  │  │                                              │      │     │
│  │  │  部署成功/失败 → /tmp/deploy-status/          │      │     │
│  │  │                   component-version.json      │      │     │
│  │  └──────────────────────────────────────────────┘      │     │
│  └────────────────────────────────────────────────────────┘     │
└──────────────────────────────────────────────────────────────────┘
```

### 4.3 数据流时序

```
时间轴 ──────────────────────────────────────────────────────→

[云端]  部署 v1.0.7 到 OuterZoneCores
          │
          │ ~3min
          ↓
[三区]  Greengrass 接收部署，下载 artifact
          │
[三区]  TransferAgent 检测新版本，SCP 传输到一区
          │ <1s
          ↓
[一区]  DeployAgent 检测新文件
          │
[一区]  greengrass-cli --merge 部署
          │ ~3s
          ↓
[一区]  部署完成，写 status.json ← 新增
          │    {"component": "com.example.Component1",
          │     "version": "1.0.7",
          │     "status": "SUCCESS",
          │     "timestamp": 1713260000}
          │
          │ 等待下次轮询 (5s)
          ↓
[三区]  TransferAgent SSH 读取 status.json ← 新增
          │
[三区]  MQTT 发布到 greengrass/inner-zone/deploy-status ← 新增
          │
          ↓
[云端]  IoT Rule 触发 StatusLambda ← 新增
          │
[云端]  更新 InnerZoneDevice Thing Shadow ← 新增
          │
          ↓
[云端]  运维查询 Shadow → 看到一区真实状态 ✅

          --- 定期全量盘点（每60秒）---

[三区]  TransferAgent SSH 执行 greengrass-cli component list
          │
[三区]  解析组件列表 → MQTT 发布 fullInventory 消息
          │
[云端]  StatusLambda 全量更新 Shadow（含已删除组件清理）
```

### 4.4 实现代码

#### 4.4.1 一区 DeployAgent（v1.5.0 完整实现）

实际部署的 DeployAgent v1.5.0 支持批量部署、Recipe 解析、状态写入：

```python
import time, os, subprocess, glob, re, shutil, json

INCOMING_DIR = '/tmp/incoming'
ARTIFACT_STAGE = '/tmp/gg-artifacts'
STATUS_DIR = '/tmp/deploy-status'
LOG = '[Zone1DeployAgent v1.5.0]'
CLI = '/greengrass/v2/bin/greengrass-cli'

os.makedirs(STATUS_DIR, exist_ok=True)
print(f'{LOG} Started - watching {INCOMING_DIR}', flush=True)

def write_status(component, version, success, error=None):
    status = {
        "component": component,
        "version": version,
        "status": "SUCCESS" if success else "FAILED",
        "error": str(error)[:200] if error else None,  # 截断错误信息
        "deployTime": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "timestamp": time.time()
    }
    path = f'{STATUS_DIR}/{component}-{version}.json'
    with open(path, 'w') as f:
        json.dump(status, f)
    os.chmod(path, 0o666)  # 确保 TransferAgent 可通过 SSH 删除
    print(f'{LOG} Status written: {path}', flush=True)

def parse_recipe(recipe_path):
    """从 recipe YAML 中读取 ComponentName, ComponentVersion, py 文件名"""
    try:
        with open(recipe_path) as f:
            content = f.read()
        name_m = re.search(r'ComponentName:\s*["\']?([^\s"\']+)', content)
        ver_m = re.search(r'ComponentVersion:\s*["\']?([^\s"\']+)', content)
        py_m = re.search(r'Run:.*?/([^\s/]+\.py)', content)
        return (name_m.group(1) if name_m else None,
                str(ver_m.group(1)) if ver_m else None,
                py_m.group(1) if py_m else None)
    except Exception:
        return None, None, None

while True:
    try:
        # 收集所有待部署的 recipe
        pending = []
        for recipe_path in glob.glob(f'{INCOMING_DIR}/*-recipe-*.yaml'):
            if os.path.exists(f'{recipe_path}.deployed'):
                continue
            comp_name, comp_ver, py_file = parse_recipe(recipe_path)
            if not all([comp_name, comp_ver, py_file]):
                continue
            py_path = f'{INCOMING_DIR}/{py_file}'
            if not os.path.exists(py_path):
                continue
            pending.append((recipe_path, comp_name, comp_ver, py_file, py_path))

        if pending:
            # 准备 artifact 目录
            for recipe_path, comp_name, comp_ver, py_file, py_path in pending:
                art_dir = f'{ARTIFACT_STAGE}/{comp_name}/{comp_ver}'
                os.makedirs(art_dir, exist_ok=True)
                shutil.copy2(py_path, art_dir)

            # 批量部署：单条 --merge 命令包含所有组件
            merge_args = []
            for _, comp_name, comp_ver, _, _ in pending:
                merge_args.extend(['--merge', f'{comp_name}={comp_ver}'])

            names = ', '.join(f'{c[1]} v{c[2]}' for c in pending)
            print(f'{LOG} Batch deploying: {names}', flush=True)

            r = subprocess.run(
                ['sudo', CLI, 'deployment', 'create'] + merge_args +
                ['--recipeDir', INCOMING_DIR, '--artifactDir', ARTIFACT_STAGE],
                capture_output=True, text=True, timeout=60
            )

            if r.returncode == 0:
                print(f'{LOG} Batch SUCCESS: {names}', flush=True)
                for recipe_path, comp_name, comp_ver, _, _ in pending:
                    open(f'{recipe_path}.deployed', 'w').close()
                    write_status(comp_name, comp_ver, success=True)
            else:
                print(f'{LOG} Batch FAILED: {r.stderr[:300]}', flush=True)
                for _, comp_name, comp_ver, _, _ in pending:
                    write_status(comp_name, comp_ver, success=False, error=r.stderr)

        time.sleep(5)
    except Exception as e:
        print(f'{LOG} Error: {e}', flush=True)
        time.sleep(5)
```

**相比初始设计的关键改进**：

| 改进 | 说明 |
|------|------|
| 批量部署 | 单条 `greengrass-cli deployment create` 包含所有待部署组件，减少部署次数 |
| Recipe 解析 | 从 YAML 中提取组件名/版本/py 文件名，无需硬编码 |
| `.deployed` 标记 | 用 `recipe.yaml.deployed` 标记已部署，避免重复部署 |
| 错误截断 | `str(error)[:200]` 防止 status.json 过大 |

#### 4.4.2 三区 TransferAgent（v1.5.1 完整实现）

实际部署的 TransferAgent v1.5.1 包含正向组件传输（仅 edge 组件）、反向状态同步、全量盘点三大功能：

```python
import time, os, subprocess, glob, shutil, json, re

ARTIFACTS_DIR = '/greengrass/v2/packages/artifacts'
RECIPES_DIR = '/greengrass/v2/packages/recipes'
ZONE1_IP = '<ZONE1_PRIVATE_IP>'
SSH_KEY = '/home/ec2-user/.ssh/zone3_to_zone1'
MARKER_DIR = '/tmp/transfer-markers'
STAGE_DIR = '/tmp/transfer-stage'
MQTT_TOPIC = 'greengrass/inner-zone/deploy-status'
LOG = '[Zone3TransferAgent v1.5.1]'
INVENTORY_INTERVAL = 12  # every 12 loops (60s) do a full inventory sync

# Gateway-only 组件，不转发到一区
# DataCollectorAgent: gateway, SSH 读一区数据 → MQTT 上报
# S3UploaderAgent: gateway, SSH 读一区 outbox → S3 上传
# ControlAgent: gateway, 订阅 IoT Core MQTT → SSH 转发到一区
# Zone3TransferAgent: 三区专有，管理转发链路本身
INFRA_SKIP = {'TransferAgent', 'DataCollectorAgent', 'S3UploaderAgent', 'ControlAgent'}

os.makedirs(MARKER_DIR, exist_ok=True)
os.makedirs(STAGE_DIR, exist_ok=True)

# --- Zone 过滤：读 recipe 判断组件是否仅在 gateway 运行 ---
def is_gateway_component(comp_name):
    """两层过滤: 1. 已知 gateway 组件名 2. Recipe 中 ggZone=gateway"""
    short = comp_name.split('.')[-1]
    for skip in INFRA_SKIP:
        if skip in short:
            return True
    try:
        for f in os.listdir(RECIPES_DIR):
            if not f.endswith('.recipe.yaml'):
                continue
            path = os.path.join(RECIPES_DIR, f)
            with open(path) as fh:
                content = fh.read()
            if f'ComponentName: "{comp_name}"' not in content and \
               f"ComponentName: '{comp_name}'" not in content and \
               f'ComponentName: {comp_name}' not in content:
                continue
            m = re.search(r'ggZone:\s*["\']?(gateway)["\']?', content)
            if m:
                return True
            return False
    except Exception:
        pass
    return False

# --- IPC 单例模式（修复内存泄漏）---
ipc_client = None

def get_ipc():
    global ipc_client
    if ipc_client is None:
        try:
            from awsiot.greengrasscoreipc import connect
            ipc_client = connect()
        except Exception as e:
            print(f'{LOG} IPC connect failed: {e}', flush=True)
    return ipc_client

def mqtt_publish(payload_dict):
    try:
        from awsiot.greengrasscoreipc.model import PublishToIoTCoreRequest, QOS
        client = get_ipc()
        if not client:
            return False
        req = PublishToIoTCoreRequest(
            topic_name=MQTT_TOPIC,
            qos=QOS.AT_LEAST_ONCE,
            payload=json.dumps(payload_dict).encode()
        )
        client.new_publish_to_iot_core().activate(req).result(timeout=5)
        return True
    except Exception as e:
        print(f'{LOG} MQTT publish failed: {e}', flush=True)
        global ipc_client
        ipc_client = None  # 失败时重置，下次重连
        return False

# --- SSH helpers ---
def ssh_exec(cmd_str, timeout=15):
    cmd = ['sudo', '-u', 'ec2-user', 'ssh', '-i', SSH_KEY,
           '-o', 'StrictHostKeyChecking=no', '-o', 'ConnectTimeout=5',
           f'ec2-user@{ZONE1_IP}', cmd_str]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    return r.stdout.strip() if r.returncode == 0 else None

def transfer(src, dst_name):
    staged = f'{STAGE_DIR}/{dst_name}'
    shutil.copy2(src, staged)
    os.chmod(staged, 0o644)
    cmd = ['sudo', '-u', 'ec2-user', 'scp', '-i', SSH_KEY, '-o', 'StrictHostKeyChecking=no',
           staged, f'ec2-user@{ZONE1_IP}:/tmp/incoming/{dst_name}']
    r = subprocess.run(cmd, capture_output=True)
    os.remove(staged)
    return r.returncode == 0

def transfer_text(content, dst_name):
    staged = f'{STAGE_DIR}/{dst_name}'
    with open(staged, 'w') as f:
        f.write(content)
    os.chmod(staged, 0o644)
    cmd = ['sudo', '-u', 'ec2-user', 'scp', '-i', SSH_KEY, '-o', 'StrictHostKeyChecking=no',
           staged, f'ec2-user@{ZONE1_IP}:/tmp/incoming/{dst_name}']
    r = subprocess.run(cmd, capture_output=True)
    os.remove(staged)
    return r.returncode == 0

# --- 全量盘点：SSH 到一区执行 greengrass-cli component list ---
def get_zone1_inventory():
    raw = ssh_exec('sudo /greengrass/v2/bin/greengrass-cli component list 2>/dev/null', timeout=20)
    if not raw:
        return None
    components = {}
    current_name = current_version = current_state = None
    for line in raw.split('\n'):
        line = line.strip()
        m_name = re.match(r'Component Name:\s*(.+)', line)
        m_ver = re.match(r'Version:\s*(.+)', line)
        m_state = re.match(r'State:\s*(.+)', line)
        if m_name:
            if current_name and current_name.startswith('com.example.'):
                components[current_name] = {'version': current_version or '', 'state': current_state or 'UNKNOWN'}
            current_name = m_name.group(1).strip()
            current_version = current_state = None
        elif m_ver:
            current_version = m_ver.group(1).strip()
        elif m_state:
            current_state = m_state.group(1).strip()
    if current_name and current_name.startswith('com.example.'):
        components[current_name] = {'version': current_version or '', 'state': current_state or 'UNKNOWN'}
    return components if components else None

def sync_full_inventory():
    inventory = get_zone1_inventory()
    if not inventory:
        return
    payload = {
        "thingName": "Zone1Core",
        "fullInventory": True,
        "components": inventory,
        "reportTime": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    }
    if mqtt_publish(payload):
        print(f'{LOG} Full inventory synced: {list(inventory.keys())}', flush=True)

# --- 部署事件状态同步 ---
def sync_deploy_status():
    raw = ssh_exec('cat /tmp/deploy-status/*.json 2>/dev/null')
    if not raw:
        return
    statuses = []
    for line in raw.replace('}{', '}\n{').split('\n'):
        line = line.strip()
        if not line:
            continue
        try:
            statuses.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    if statuses:
        payload = {
            "thingName": "Zone1Core",
            "statuses": statuses,
            "reportTime": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        }
        if mqtt_publish(payload):
            ssh_exec('sudo rm -f /tmp/deploy-status/*.json')

# --- 主循环 ---
loop_count = 0
while True:
    try:
        # 正向: 传输新组件到一区（仅 edge 组件）
        for comp_dir in glob.glob(f'{ARTIFACTS_DIR}/com.example.*/'):
            comp_name = os.path.basename(comp_dir.rstrip('/'))
            if is_gateway_component(comp_name):
                continue
            # ... 转发逻辑（见完整代码 zone3-transfer-agent-1.5.0.py）

        # 反向: 同步部署事件状态
        sync_deploy_status()

        # 反向: 定期全量盘点同步（每60秒一次）
        loop_count += 1
        if loop_count % INVENTORY_INTERVAL == 0:
            sync_full_inventory()

        time.sleep(5)
    except Exception as e:
        print(f'{LOG} Error: {e}', flush=True)
        time.sleep(5)
```

**组件区域划分**：

| 组件 | 运行区域 | 是否转发到一区 | 说明 |
|------|---------|--------------|------|
| WindpowerSimulator | 一区 (edge) | ✅ 转发 | 业务组件，产生遥测数据 |
| Zone1DeployAgent | 一区 (edge) | ✅ 转发 | 管理一区本地部署 |
| ControlAgent | 一区 (edge) | ✅ 转发 | 接收控制命令 |
| DataCollectorAgent | 三区 (gateway) | ❌ 跳过 | SSH 读一区数据 → MQTT 上报 |
| S3UploaderAgent | 三区 (gateway) | ❌ 跳过 | SSH 读一区 outbox → S3 上传 |
| Zone3TransferAgent | 三区 (gateway) | ❌ 跳过 | 管理转发链路本身 |

**相比 v1.4.0 的关键改进**：

| 改进 | 说明 |
|------|------|
| Zone 过滤（v1.5.1） | 两层过滤：已知 gateway 组件名 + Recipe `ggZone` 字段检查，仅转发 edge 组件 |
| IPC 单例模式 | 全局 `ipc_client` + `get_ipc()`，避免每次 MQTT 发布都新建连接导致内存泄漏 |
| IPC 重连 | 发布失败时 `ipc_client = None`，下次自动重连 |
| 全量盘点同步 | 每 60 秒 SSH 执行 `greengrass-cli component list`，解析组件列表并上报 |
| `sudo -u ec2-user` | SSH/SCP 命令通过 `sudo -u ec2-user` 执行，因 Greengrass 以 root 运行组件 |
| Staging 目录 | 先 copy 到 STAGE_DIR 再 SCP，避免传输中修改导致的竞态条件 |

#### 4.4.3 TransferAgent Recipe（v1.5.1 MQTT 权限）

从 v1.1.0 起添加了 MQTT 发布权限，用于状态回传和全量盘点上报：

```yaml
---
RecipeFormatVersion: '2020-01-25'
ComponentName: com.example.Zone3TransferAgent
ComponentVersion: '1.5.1'
ComponentDescription: 'Zone3 transfer agent - forwards edge components to Zone1, syncs status'
ComponentPublisher: System
ComponentConfiguration:
  DefaultConfiguration:
    accessControl:
      aws.greengrass.ipc.mqttproxy:
        com.example.Zone3TransferAgent:mqttproxy:1:
          policyDescription: Allow publishing deploy status to cloud
          operations:
            - aws.greengrass#PublishToIoTCore
          resources:
            - greengrass/inner-zone/deploy-status
Manifests:
  - Platform:
      os: linux
    Lifecycle:
      Run: python3 -u {artifacts:path}/zone3-transfer-agent-1.5.1.py
    Artifacts:
      - URI: s3://iec104-greengrass-components-1769048317/com.example.Zone3TransferAgent/1.5.1/zone3-transfer-agent-1.5.1.py
```

#### 4.4.4 云端 StatusLambda（当前部署版本，含 fullInventory 支持）

当前部署的 `lambda/gg-status/index.py` 处理两种消息类型：部署事件状态 + 全量盘点：

```python
import json
import boto3
from datetime import datetime

iot = boto3.client("iot-data")


def lambda_handler(event, context):
    thing_name = event.get("thingName", "Zone1Core")
    report_time = event.get("reportTime")
    is_full_inventory = event.get("fullInventory", False)

    if is_full_inventory:
        # 全量盘点: 替换整个 components 部分
        inventory = event.get("components", {})
        components = {}
        for comp_name, info in inventory.items():
            components[comp_name] = {
                "version": info.get("version", ""),
                "state": info.get("state", "UNKNOWN"),
                "syncSource": "real_inner_zone_report",
                "reportTime": report_time,
            }

        # 读取现有 Shadow，将已删除的组件设为 null（从 Shadow 中移除）
        try:
            existing = iot.get_thing_shadow(thingName=thing_name)
            shadow = json.loads(existing["payload"].read())
            old_components = shadow.get("state", {}).get("reported", {}).get("components", {})
            for old_name in old_components:
                if old_name not in components:
                    components[old_name] = None
        except Exception:
            pass

        payload = {
            "state": {
                "reported": {
                    "components": components,
                    "syncMethod": "full_inventory",
                    "lastReportTime": report_time,
                    "syncTime": datetime.utcnow().isoformat() + "Z"
                }
            }
        }
        iot.update_thing_shadow(
            thingName=thing_name,
            payload=json.dumps(payload)
        )
        return {"statusCode": 200, "mode": "full_inventory", "components": len(inventory)}

    # 部署事件状态: 增量合并到现有 Shadow
    statuses = event.get("statuses", [])
    if not statuses:
        return {"statusCode": 200, "message": "no statuses"}

    try:
        existing = iot.get_thing_shadow(thingName=thing_name)
        shadow = json.loads(existing["payload"].read())
        components = shadow.get("state", {}).get("reported", {}).get("components", {})
    except Exception:
        components = {}

    for s in statuses:
        components[s["component"]] = {
            "version": s["version"],
            "status": s["status"],
            "error": s.get("error"),
            "deployTime": s.get("deployTime"),
            "syncSource": "real_inner_zone_report"
        }

    payload = {
        "state": {
            "reported": {
                "components": components,
                "syncMethod": "real_status_report",
                "lastReportTime": report_time,
                "syncTime": datetime.utcnow().isoformat() + "Z"
            }
        }
    }
    iot.update_thing_shadow(
        thingName=thing_name,
        payload=json.dumps(payload)
    )
    return {"statusCode": 200, "mode": "deploy_status", "updated": len(statuses)}
```

#### 4.4.5 IoT Rule

```sql
-- Rule Query
SELECT * FROM 'greengrass/inner-zone/deploy-status'

-- Action: 触发 StatusLambda
```

CDK 实现：

```typescript
import * as iot from 'aws-cdk-lib/aws-iot';

// IoT Rule
new iot.CfnTopicRule(this, 'InnerZoneStatusRule', {
  topicRulePayload: {
    sql: "SELECT * FROM 'greengrass/inner-zone/deploy-status'",
    actions: [{
      lambda: { functionArn: statusLambda.functionArn }
    }],
    ruleDisabled: false,
  },
});

// 允许 IoT Rule 调用 Lambda
statusLambda.addPermission('IoTInvoke', {
  principal: new iam.ServicePrincipal('iot.amazonaws.com'),
});
```

### 4.5 查询一区真实状态

```bash
aws iot-data get-thing-shadow \
  --thing-name Zone1Core \
  --region cn-north-1 \
  --output text | jq '.state.reported.components'

# 返回示例
{
  "com.example.Component1": {
    "version": "1.0.7",
    "status": "SUCCESS",
    "deployTime": "2026-04-16T15:30:00Z",
    "syncSource": "real_inner_zone_report"    # ← 真实上报
  },
  "com.example.Component2": {
    "version": "2.1.0",
    "status": "FAILED",                       # ← 能看到失败
    "error": "Recipe validation failed",
    "deployTime": "2026-04-16T15:30:05Z",
    "syncSource": "real_inner_zone_report"
  }
}
```

---

## 5. 方案对比与建议

### 5.1 详细对比

| 维度 | 方案一：云端镜像同步 | 方案二：真实状态回传 |
|------|-------------------|-------------------|
| **准确性** | ⚠️ 推断（三区=一区） | ✅ 一区真实状态 |
| **故障感知** | ❌ 一区失败不可见 | ✅ 能看到 FAILED + 错误原因 |
| **延迟** | 5 分钟（EventBridge 周期） | 5~10s（TransferAgent 轮询间隔 5s） |
| **改动范围** | 新增 1 个 Lambda + EventBridge | DeployAgent v1.5.0 + TransferAgent v1.5.1 + StatusLambda + IoT Rule |
| **新增代码量** | ~30 行 | ~300 行（含全量盘点、IPC 单例、批量部署） |
| **新增 AWS 资源** | Lambda, EventBridge Rule | Lambda, IoT Rule |
| **运维复杂度** | 低 | 中（多了 SSH 反向读取链路） |
| **月度成本** | ~¥0（Lambda 免费额度内） | ~¥0（Lambda + IoT Rule 免费额度内） |

### 5.2 推荐策略

**分阶段实施**：

```
阶段一（立即）: 部署方案一
  → 快速获得云端可视化能力
  → 0.5 天完成

阶段二（生产前）: 叠加方案二
  → 在方案一基础上增加真实状态回传
  → 两个 Shadow 字段共存:
    - syncSource: "mirrored_from_outer_zone"  (方案一)
    - syncSource: "real_inner_zone_report"     (方案二)
  → 方案二的数据覆盖方案一，实现渐进增强
```

### 5.3 Thing Shadow 统一数据结构

```json
{
  "state": {
    "reported": {
      "components": {
        "com.example.Component1": {
          "version": "1.0.7",
          "status": "SUCCESS",
          "deployTime": "2026-04-16T15:30:00Z",
          "syncSource": "real_inner_zone_report"
        }
      },
      "syncMethod": "real_status_report",
      "lastReportTime": "2026-04-16T15:30:30Z",
      "syncTime": "2026-04-16T15:30:32Z"
    }
  }
}
```

| 字段 | 说明 |
|------|------|
| `components.{name}.version` | 组件版本 |
| `components.{name}.status` | SUCCESS / FAILED / RUNNING |
| `components.{name}.syncSource` | `mirrored_from_outer_zone` 或 `real_inner_zone_report` |
| `components.{name}.error` | 失败原因（仅方案二） |
| `components.{name}.deployTime` | 部署时间（仅方案二） |
| `syncMethod` | 当前生效的同步方式 |

## 6. 已知问题与修复

### 状态文件权限导致重复上报（已修复）

**问题**：DeployAgent 以 root 运行，写入的 status.json 属于 root。TransferAgent 通过 `ec2-user` SSH 执行 `rm` 无法删除，导致同一状态被重复上报。

**修复**：
1. DeployAgent 写文件后 `os.chmod(path, 0o666)` — 让任何用户可删除
2. TransferAgent cleanup 改用 `sudo rm -f` — 确保有权限删除

---

## 7. 实施清单

### 方案一

- [x] 创建 Zone1Core Thing（已存在）
- [x] 编写 SyncLambda 函数（`lambda/gg-sync/index.py`）
- [x] 配置 EventBridge 定时规则（每 5 分钟，`gg-zone-sync-schedule`）
- [x] 配置 Lambda IAM 权限（`GGSyncLambdaRole`）
- [x] 验证 Thing Shadow 数据

### 方案二（在方案一基础上）

- [x] 修改 DeployAgent v1.5.0：部署后写 status.json + chmod 666 + 批量部署
- [x] 修改 TransferAgent v1.5.1：反向读取 + MQTT 发布 + sudo rm cleanup + IPC 单例 + 全量盘点同步 + Zone 过滤
- [x] 更新 TransferAgent Recipe：添加 MQTT 发布权限
- [x] 编写 StatusLambda 函数（`lambda/gg-status/index.py`）
- [x] 创建 IoT Rule（`gg_inner_zone_deploy_status`）
- [x] 端到端测试：Component1 v1.1.0 部署 → 传输 → 一区部署 → 状态回传 → Shadow 更新
- [ ] 测试失败场景：一区部署失败时 Shadow 显示 FAILED
- [x] 全量盘点同步：TransferAgent v1.5.1 每 60 秒 SSH 执行 greengrass-cli 获取完整组件列表
- [x] StatusLambda 增强：处理 fullInventory 消息类型（全量替换 + 已删除组件清理）
- [x] Zone 过滤：TransferAgent v1.5.1 仅转发 edge 组件，跳过 gateway-only 组件（TransferAgent、DataCollectorAgent、S3UploaderAgent）

### 部署注意事项

1. **一区 `/tmp/incoming` 目录权限**：必须设为 777，否则 TransferAgent 通过 ec2-user SCP 写入会 Permission denied
   ```bash
   sudo chmod 777 /tmp/incoming
   ```
2. **一区 `/tmp/deploy-status` 目录**：DeployAgent 启动时自动创建，无需手动处理
3. **Greengrass 同版本缓存**：修改同版本号的 artifact 后 Greengrass 不会重新下载，必须升版本号或通过 `greengrass-cli component restart` 重启

---

## 8. 端到端验证记录（2026-04-16）

### 环境

| 角色 | Thing Name | EC2 | 私网 IP |
|------|-----------|-----|---------|
| 三区 | Zone3ProxyDevice | <ZONE3_INSTANCE_ID> (t3.small) | <ZONE3_PRIVATE_IP> |
| 一区 | Zone1Core | <ZONE1_INSTANCE_ID> (t3.small) | <ZONE1_PRIVATE_IP> |

### 方案一验证 ✅

1. 部署 Lambda `gg-zone-sync` + EventBridge 每 5 分钟触发
2. 手动调用 Lambda → 成功读取三区组件列表 → 写入 Zone1Core Thing Shadow
3. Shadow 显示 Component2 v1.0.7 和 TestSensor v1.0.1，syncSource: `mirrored_from_zone3`

### 方案二验证 ✅

1. 部署 DeployAgent v1.5.0 到一区、TransferAgent v1.5.1 到三区
2. 部署 StatusLambda `gg-zone-status` + IoT Rule `gg_inner_zone_deploy_status`
3. 手动在一区写入 status.json → TransferAgent SSH 读取 → MQTT 上报 → Shadow 更新
4. Shadow 中 Component2 显示 syncSource: `real_inner_zone_report`

### 端到端全链路验证 ✅

推送 Component1 v1.1.0 新版本，验证完整链路：

```
09:43  云端部署 Component1 v1.1.0 → Thing Group Zone3Cores
09:46  三区 Greengrass 接收，TransferAgent 检测到新组件
09:48:22  TransferAgent SCP 传输到一区 → SUCCESS
09:48:19  一区 DeployAgent 部署完成 → 写 status.json
09:48:23  TransferAgent SSH 读取状态 → MQTT 上报云端
09:48:23  IoT Rule → StatusLambda → Zone1Core Thing Shadow 更新
```

最终 Shadow 状态：

```
com.example.Component1: v1.1.0 | SUCCESS | real_inner_zone_report | 09:48:19
com.example.Component2: v1.0.7 | RUNNING | mirrored_from_zone3
com.example.TestSensor: v1.0.1 | RUNNING | mirrored_from_zone3
```

### 发现的问题与修复

| 问题 | 原因 | 修复 |
|------|------|------|
| SCP 传输 Permission denied | 一区 `/tmp/incoming` 目录属于 root (755) | `chmod 777 /tmp/incoming` |
| 状态文件无法被 cleanup 删除 | DeployAgent 以 root 写文件，TransferAgent 用 ec2-user 删 | DeployAgent 加 `chmod 666`，TransferAgent 改用 `sudo rm` |
| 同版本代码更新不生效 | Greengrass 缓存同版本 artifact 不重新下载 | 需要升版本号或重启组件 |
