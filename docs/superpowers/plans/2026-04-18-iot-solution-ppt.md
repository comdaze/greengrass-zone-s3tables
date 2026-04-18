# 新能源工业物联网 PPT 实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 制作两份 PPT（技术详版 20-22 页 + 业务简版 10-12 页），展示基于 AWS IoT & Greengrass 的新能源工业物联网端到端解决方案。

**Architecture:** 先用 draw.io skill 生成 5 张 AWS 架构图并导出 PNG，再用 Marp 格式写 Markdown 幻灯片内容（嵌入 PNG 图片），最后用 document-skills:pptx skill 转换为 PPTX 文件。两个版本复用同一套图表（业务版用简化架构图）。

**Tech Stack:** draw.io (jgraph/drawio-mcp skill + CLI export), Marp Markdown, document-skills:pptx skill, AWS Architecture Icons

**Spec:** `docs/superpowers/specs/2026-04-18-iot-solution-ppt-design.md`

---

## 前置知识：draw.io AWS 图标

draw.io 的 AWS Architecture Icons 4 库使用以下 style 模式。生成图表 XML 时，先用 `search_shapes` MCP 工具（需要添加远程 MCP `https://mcp.draw.io/mcp`）搜索精确样式，或直接使用以下常用样式：

```
# AWS 分组容器
AWS Cloud:  shape=mxgraph.aws4.group;grIcon=mxgraph.aws4.group_aws_cloud;
VPC:        shape=mxgraph.aws4.group;grIcon=mxgraph.aws4.group_vpc;
Region:     shape=mxgraph.aws4.group;grIcon=mxgraph.aws4.group_region;

# AWS 服务图标（48x48 或 78x78）
IoT Core:       shape=mxgraph.aws4.resourceIcon;resIcon=mxgraph.aws4.iot_core;
IoT Greengrass: shape=mxgraph.aws4.resourceIcon;resIcon=mxgraph.aws4.iot_greengrass;
Lambda:         shape=mxgraph.aws4.resourceIcon;resIcon=mxgraph.aws4.lambda;
S3:             shape=mxgraph.aws4.resourceIcon;resIcon=mxgraph.aws4.s3;
EventBridge:    shape=mxgraph.aws4.resourceIcon;resIcon=mxgraph.aws4.eventbridge;
CloudWatch:     shape=mxgraph.aws4.resourceIcon;resIcon=mxgraph.aws4.cloudwatch;
Kinesis:        shape=mxgraph.aws4.resourceIcon;resIcon=mxgraph.aws4.kinesis;
EC2:            shape=mxgraph.aws4.resourceIcon;resIcon=mxgraph.aws4.ec2;
Thing Shadow:   shape=mxgraph.aws4.resourceIcon;resIcon=mxgraph.aws4.iot_device_shadow;(非官方名，需 search_shapes 确认)
```

**重要**：以上 style 名称可能不完全准确。每个图表的第一步应使用 drawio MCP 的 `search_shapes` 工具验证样式名，或生成后打开 .drawio 文件在编辑器中微调。

**XML 参考**：生成 XML 前必须获取 https://raw.githubusercontent.com/jgraph/drawio-mcp/main/shared/xml-reference.md 了解完整语法规则。

**draw.io CLI 导出命令**（macOS）：
```bash
/Applications/draw.io.app/Contents/MacOS/draw.io -x -f png -e -b 10 --scale 2 -o output.drawio.png input.drawio
```

---

## File Structure

```
docs/ppt/
├── technical/
│   └── technical-slides.md          # 技术详版 Marp Markdown（CREATE）
├── business/
│   └── business-slides.md           # 业务简版 Marp Markdown（CREATE）
└── assets/
    └── diagrams/
        ├── e2e-architecture.drawio          # 技术版端到端架构图（CREATE）
        ├── e2e-architecture.drawio.png      # 导出 PNG（CREATE）
        ├── e2e-architecture-simple.drawio   # 业务版简化架构图（CREATE）
        ├── e2e-architecture-simple.drawio.png
        ├── cross-zone-deploy.drawio         # 跨区部署流程图（CREATE）
        ├── cross-zone-deploy.drawio.png
        ├── status-sync.drawio               # 状态同步流程图（CREATE）
        ├── status-sync.drawio.png
        ├── ota-upgrade.drawio               # OTA 升级流程图（CREATE）
        ├── ota-upgrade.drawio.png
        ├── data-pipeline.drawio             # 数据分析管道图（CREATE）
        └── data-pipeline.drawio.png
```

最终输出（由 document-skills:pptx 生成）：
```
docs/ppt/
├── technical/
│   └── technical-slides.pptx        # 技术详版 PPTX（CREATE）
└── business/
    └── business-slides.pptx         # 业务简版 PPTX（CREATE）
```

---

## Task 1: 创建目录结构

**Files:**
- Create: `docs/ppt/technical/`, `docs/ppt/business/`, `docs/ppt/assets/diagrams/`

- [ ] **Step 1: 创建所有目录**

```bash
mkdir -p docs/ppt/technical docs/ppt/business docs/ppt/assets/diagrams
```

- [ ] **Step 2: 验证目录结构**

```bash
find docs/ppt -type d
```

Expected:
```
docs/ppt
docs/ppt/technical
docs/ppt/business
docs/ppt/assets
docs/ppt/assets/diagrams
```

- [ ] **Step 3: Commit**

```bash
git add docs/ppt
git commit -m "chore: create PPT directory structure"
```

---

## Task 2: 生成端到端架构图（技术版）

**Files:**
- Create: `docs/ppt/assets/diagrams/e2e-architecture.drawio`
- Create: `docs/ppt/assets/diagrams/e2e-architecture.drawio.png`

**图表内容描述**：

展示完整的工业物联网端到端架构，从左到右或从上到下分层：

```
┌─────────────────────────────────────────────────────────────────┐
│                        AWS Cloud (cn-north-1)                    │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────────────┐ │
│  │ IoT Core │  │  Lambda  │  │    S3    │  │  EventBridge     │ │
│  │ (MQTT/   │  │(状态处理)│  │(组件存储)│  │  (定时触发)      │ │
│  │ Rules)   │  │          │  │          │  │                  │ │
│  └────┬─────┘  └──────────┘  └──────────┘  └──────────────────┘ │
│       │        ┌──────────┐  ┌──────────┐  ┌──────────────────┐ │
│       │        │  Thing   │  │ Kinesis  │  │   CloudWatch     │ │
│       │        │  Shadow  │  │  Streams │  │   (监控告警)     │ │
│       │        │(数字孪生)│  │(数据流)  │  │                  │ │
│       │        └──────────┘  └──────────┘  └──────────────────┘ │
└───────┼─────────────────────────────────────────────────────────┘
        │ TLS/MQTT
┌───────┼──────────────────────────────┐
│  三区（Zone 3）- 联网边缘网关         │
│  ┌──────────────────────────────────┐│
│  │  Greengrass Nucleus              ││
│  │  ├─ Transfer Agent (跨区传输)    ││
│  │  ├─ 协议适配组件                 ││
│  │  │  (Modbus/IEC104/OPC-UA)       ││
│  │  └─ 业务组件                     ││
│  └──────────────────────────────────┘│
└───────┼──────────────────────────────┘
        │ SSH/SCP (单向: Zone3→Zone1)
┌───────┼──────────────────────────────┐
│  一区（Zone 1）- 离线边缘网关         │
│  ┌──────────────────────────────────┐│
│  │  Greengrass Nucleus (离线)       ││
│  │  ├─ Deploy Agent (本地部署)      ││
│  │  ├─ 协议适配组件                 ││
│  │  └─ 业务组件                     ││
│  └──────────────────────────────────┘│
└───────┼──────────────────────────────┘
        │ Modbus/IEC104/OPC-UA
┌───────┼──────────────────────────────┐
│  现场设备层                           │
│  风机PLC  储能BMS  传感器  智能电表    │
└──────────────────────────────────────┘
```

- [ ] **Step 1: 获取 draw.io XML 参考**

```bash
curl -sL https://raw.githubusercontent.com/jgraph/drawio-mcp/main/shared/xml-reference.md -o /tmp/drawio-xml-reference.md
```

读取 `/tmp/drawio-xml-reference.md` 了解完整的 XML 语法、edge routing、container 用法。

- [ ] **Step 2: 使用 drawio skill 生成架构图**

调用 `/drawio` skill 生成 `docs/ppt/assets/diagrams/e2e-architecture.drawio`。

提示词：
> 创建一个 AWS 工业物联网端到端架构图。从上到下四层：AWS Cloud 层（IoT Core, Lambda, S3, EventBridge, Thing Shadow, Kinesis, CloudWatch）、三区边缘层（Greengrass Nucleus + Transfer Agent + 协议适配）、一区边缘层（Greengrass Nucleus 离线 + Deploy Agent）、现场设备层（风机PLC、储能BMS、传感器、智能电表）。AWS Cloud 用 AWS Cloud 分组容器，每个服务用 AWS 4 图标。三区和一区用虚线框表示安全区域。三区到云端用 TLS/MQTT 连线，三区到一区用 SSH/SCP 单向连线，一区到设备层用 Modbus/IEC104/OPC-UA 连线。中文标注。

- [ ] **Step 3: 导出为 PNG**

```bash
/Applications/draw.io.app/Contents/MacOS/draw.io -x -f png -e -b 10 --scale 2 -o docs/ppt/assets/diagrams/e2e-architecture.drawio.png docs/ppt/assets/diagrams/e2e-architecture.drawio
```

- [ ] **Step 4: 验证 PNG 生成**

```bash
ls -la docs/ppt/assets/diagrams/e2e-architecture.drawio.png
file docs/ppt/assets/diagrams/e2e-architecture.drawio.png
```

Expected: PNG image, 非零大小

- [ ] **Step 5: Commit**

```bash
git add docs/ppt/assets/diagrams/e2e-architecture.drawio docs/ppt/assets/diagrams/e2e-architecture.drawio.png
git commit -m "feat: add end-to-end IoT architecture diagram (technical)"
```

---

## Task 3: 生成端到端架构图（业务简化版）

**Files:**
- Create: `docs/ppt/assets/diagrams/e2e-architecture-simple.drawio`
- Create: `docs/ppt/assets/diagrams/e2e-architecture-simple.drawio.png`

**图表内容描述**：

简化版，面向业务人员，隐藏一区/三区等技术概念：

```
┌─────────────────────────────┐
│        云端管理平台           │
│  远程监控 / OTA升级 / 数据分析│
└───────────┬─────────────────┘
            │ 安全加密通道
┌───────────┼─────────────────┐
│      智能边缘网关             │
│  数据采集 / 本地处理 / 协议转换│
└───────────┬─────────────────┘
            │ 工业协议
┌───────────┼─────────────────┐
│        现场设备               │
│  风机 / 储能系统 / 传感器      │
└─────────────────────────────┘
```

- [ ] **Step 1: 使用 drawio skill 生成简化架构图**

调用 `/drawio` skill 生成 `docs/ppt/assets/diagrams/e2e-architecture-simple.drawio`。

提示词：
> 创建一个简化的工业物联网三层架构图，面向业务人员。从上到下三层，每层用圆角矩形容器：(1) 云端管理平台 — 内含图标：远程监控、OTA升级、数据分析、设备管理。(2) 智能边缘网关 — 内含图标：数据采集、本地处理、协议转换。(3) 现场设备 — 内含图标：风力发电机、储能系统、传感器、智能电表。层之间用粗箭头连接，标注"安全加密通道"和"工业协议"。配色清爽专业，中文标注。不要出现 AWS、Greengrass、一区、三区等技术术语。

- [ ] **Step 2: 导出为 PNG**

```bash
/Applications/draw.io.app/Contents/MacOS/draw.io -x -f png -e -b 10 --scale 2 -o docs/ppt/assets/diagrams/e2e-architecture-simple.drawio.png docs/ppt/assets/diagrams/e2e-architecture-simple.drawio
```

- [ ] **Step 3: 验证并 Commit**

```bash
ls -la docs/ppt/assets/diagrams/e2e-architecture-simple.drawio.png
git add docs/ppt/assets/diagrams/e2e-architecture-simple.*
git commit -m "feat: add simplified IoT architecture diagram (business)"
```

---

## Task 4: 生成跨区部署流程图

**Files:**
- Create: `docs/ppt/assets/diagrams/cross-zone-deploy.drawio`
- Create: `docs/ppt/assets/diagrams/cross-zone-deploy.drawio.png`

**图表内容描述**：

展示组件从云端到一区的完整部署链路，使用时序图或流程图风格：

```
运维人员           AWS Cloud          Zone3 网关           Zone1 网关
  │                  │                   │                    │
  │ create-deployment│                   │                    │
  │─────────────────>│                   │                    │
  │                  │ 下载组件到 S3      │                    │
  │                  │──────────────────>│                    │
  │                  │                   │ Greengrass 下载     │
  │                  │                   │ artifact            │
  │                  │                   │                    │
  │                  │                   │ TransferAgent 检测  │
  │                  │                   │ 新组件              │
  │                  │                   │                    │
  │                  │                   │ staging + chmod     │
  │                  │                   │                    │
  │                  │                   │ SCP 传输到 Zone1    │
  │                  │                   │───────────────────>│
  │                  │                   │                    │ DeployAgent 检测
  │                  │                   │                    │ 本地部署
  │                  │                   │                    │ greengrass-cli
  │                  │                   │                    │ --merge
  │                  │                   │   SSH 读取状态      │
  │                  │                   │<───────────────────│ 写 status.json
  │                  │  MQTT 发布状态     │                    │
  │                  │<──────────────────│                    │
  │                  │ IoT Rule → Lambda │                    │
  │                  │ → Thing Shadow    │                    │
  │  部署状态可查     │                   │                    │
  │<─────────────────│                   │                    │
```

- [ ] **Step 1: 使用 drawio skill 生成流程图**

调用 `/drawio` skill 生成 `docs/ppt/assets/diagrams/cross-zone-deploy.drawio`。

提示词：
> 创建一个跨安全区组件部署的时序图/流程图。四个参与者从左到右：运维人员、AWS Cloud（含 S3/IoT Core/Lambda/Thing Shadow）、三区网关（Greengrass + TransferAgent）、一区网关（Greengrass + DeployAgent）。流程：(1) 运维人员发起 create-deployment，(2) Greengrass 从 S3 下载组件 artifact，(3) TransferAgent 检测新组件 → staging 目录 + chmod 644，(4) SCP 传输 .py + recipe 到 Zone1 /tmp/incoming，(5) DeployAgent 检测新文件 → greengrass-cli deploy --merge，(6) 部署成功写 status.json，(7) TransferAgent SSH 反向读取状态 → MQTT 发布到 IoT Core，(8) IoT Rule → Lambda → 更新 Thing Shadow，(9) 运维人员可查询部署状态。标注关键时间：总耗时约 3.5 分钟。中文标注。

- [ ] **Step 2: 导出 PNG 并 Commit**

```bash
/Applications/draw.io.app/Contents/MacOS/draw.io -x -f png -e -b 10 --scale 2 -o docs/ppt/assets/diagrams/cross-zone-deploy.drawio.png docs/ppt/assets/diagrams/cross-zone-deploy.drawio
git add docs/ppt/assets/diagrams/cross-zone-deploy.*
git commit -m "feat: add cross-zone deployment flow diagram"
```

---

## Task 5: 生成状态同步流程图

**Files:**
- Create: `docs/ppt/assets/diagrams/status-sync.drawio`
- Create: `docs/ppt/assets/diagrams/status-sync.drawio.png`

**图表内容描述**：

左右对比两种状态同步方案：

```
方案一：云端镜像（左侧）          方案二：真实状态上报（右侧）
┌────────────────────┐         ┌────────────────────────────┐
│ EventBridge        │         │ Zone1 DeployAgent           │
│ (每5分钟触发)      │         │ 写 status.json              │
│        ↓           │         │          ↓                  │
│ Lambda gg-zone-sync│         │ Zone3 TransferAgent          │
│ 查询 Zone3 组件列表│         │ SSH 读取 status.json         │
│        ↓           │         │          ↓                  │
│ 更新 Zone1         │         │ MQTT 发布到 IoT Core         │
│ Thing Shadow       │         │          ↓                  │
│ (mirrored)         │         │ IoT Rule → Lambda            │
│                    │         │          ↓                  │
│ 延迟: ~5分钟       │         │ 更新 Thing Shadow (real)      │
│ 准确度: 近似       │         │                              │
└────────────────────┘         │ 延迟: ~30-60秒               │
                               │ 准确度: 精确                  │
                               └────────────────────────────┘
```

- [ ] **Step 1: 使用 drawio skill 生成流程图**

调用 `/drawio` skill 生成 `docs/ppt/assets/diagrams/status-sync.drawio`。

提示词：
> 创建一个左右对比的状态同步流程图。左侧"方案一：云端镜像"：EventBridge 每5分钟触发 → Lambda(gg-zone-sync) → 查询 Zone3 已安装组件列表 → 更新 Zone1 Thing Shadow (syncSource=mirrored)。底部标注：延迟~5分钟，准确度=近似。右侧"方案二：真实状态上报"：Zone1 DeployAgent 写 status.json → Zone3 TransferAgent SSH 读取 → MQTT 发布到 greengrass/inner-zone/deploy-status → IoT Rule 触发 Lambda(gg-zone-status) → 读取现有 Shadow → 合并更新 Thing Shadow (syncSource=real)。底部标注：延迟~30-60秒，准确度=精确。两个方案用不同颜色区分（蓝色/绿色）。中文标注。使用 AWS 图标表示 AWS 服务。

- [ ] **Step 2: 导出 PNG 并 Commit**

```bash
/Applications/draw.io.app/Contents/MacOS/draw.io -x -f png -e -b 10 --scale 2 -o docs/ppt/assets/diagrams/status-sync.drawio.png docs/ppt/assets/diagrams/status-sync.drawio
git add docs/ppt/assets/diagrams/status-sync.*
git commit -m "feat: add status sync comparison diagram"
```

---

## Task 6: 生成 OTA 远程升级流程图

**Files:**
- Create: `docs/ppt/assets/diagrams/ota-upgrade.drawio`
- Create: `docs/ppt/assets/diagrams/ota-upgrade.drawio.png`

**图表内容描述**：

展示组件级 OTA 远程升级的完整流程，强调零现场干预：

```
 ┌───────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐
 │ 1.云端发布 │───>│ 2.自动分发│───>│ 3.跨区传输│───>│ 4.本地部署│
 │ 一键操作   │    │ S3→Zone3 │    │ SCP→Zone1│    │ CLI部署  │
 └───────────┘    └──────────┘    └──────────┘    └────┬─────┘
                                                       │
 ┌───────────┐    ┌──────────┐    ┌──────────┐         │
 │ 7.版本回滚 │<───│ 6.异常告警│<───│ 5.状态回报│<────────┘
 │ 支持回退   │    │ CloudWatch│    │ Shadow更新│
 └───────────┘    └──────────┘    └──────────┘
```

- [ ] **Step 1: 使用 drawio skill 生成流程图**

调用 `/drawio` skill 生成 `docs/ppt/assets/diagrams/ota-upgrade.drawio`。

提示词：
> 创建一个 OTA 远程升级流程图，环形流程。步骤：(1) 云端一键发布 — 运维人员在云端发起组件升级 create-deployment，(2) 自动分发 — Greengrass 从 S3 下载新版本 artifact 到三区网关，(3) 跨区传输 — TransferAgent 自动 SCP 传输到一区网关，(4) 本地部署 — DeployAgent 自动执行 greengrass-cli 部署，(5) 状态回报 — 部署结果通过 MQTT 上报到 Thing Shadow，(6) 异常告警 — CloudWatch 监控部署状态、异常自动告警，(7) 版本回滚 — 支持回退到上一版本。用圆角矩形表示每个步骤，箭头连接成环形。关键优势标注：零现场干预、版本可控、组件粒度。中文标注。使用 AWS 图标。

- [ ] **Step 2: 导出 PNG 并 Commit**

```bash
/Applications/draw.io.app/Contents/MacOS/draw.io -x -f png -e -b 10 --scale 2 -o docs/ppt/assets/diagrams/ota-upgrade.drawio.png docs/ppt/assets/diagrams/ota-upgrade.drawio
git add docs/ppt/assets/diagrams/ota-upgrade.*
git commit -m "feat: add OTA remote upgrade flow diagram"
```

---

## Task 7: 生成数据分析管道图

**Files:**
- Create: `docs/ppt/assets/diagrams/data-pipeline.drawio`
- Create: `docs/ppt/assets/diagrams/data-pipeline.drawio.png`

**图表内容描述**：

从左到右的数据流管道：

```
现场设备          边缘网关           AWS Cloud                    业务应用
┌──────┐      ┌──────────┐    ┌──────────────────────┐    ┌─────────────┐
│风机PLC│─────>│Greengrass│───>│IoT Core 规则引擎     │───>│设备健康监测  │
│储能BMS│ OPC  │协议适配  │MQTT│    ↓          ↓      │    │发电效率分析  │
│传感器 │ UA   │边缘预处理│    │ Kinesis    S3 Data  │    │储能调度优化  │
│智能电表│IEC104│数据过滤  │    │ Streams    Lake     │    │预测性维护    │
└──────┘      │本地缓存  │    │    ↓          ↓      │    │智能交易决策  │
              └──────────┘    │ 分析服务(Athena/    │    └─────────────┘
                              │ QuickSight/SageMaker)│
                              └──────────────────────┘
```

- [ ] **Step 1: 使用 drawio skill 生成管道图**

调用 `/drawio` skill 生成 `docs/ppt/assets/diagrams/data-pipeline.drawio`。

提示词：
> 创建一个从左到右的数据分析管道图。四列：(1) 现场设备层 — 风机PLC、储能BMS、传感器、智能电表（用设备图标），(2) 边缘网关层 — Greengrass 协议适配（Modbus/IEC104/OPC-UA）、边缘预处理、数据过滤、本地缓存，(3) AWS 云端层 — IoT Core 规则引擎接收 MQTT 数据、分流到 Kinesis Data Streams（实时）和 S3 Data Lake（批量），再到分析服务（Athena 查询、QuickSight 可视化、SageMaker 机器学习），(4) 业务应用层 — 设备健康监测、发电效率分析、储能调度优化、预测性维护、智能交易决策。用 AWS 图标表示所有 AWS 服务。中文标注。

- [ ] **Step 2: 导出 PNG 并 Commit**

```bash
/Applications/draw.io.app/Contents/MacOS/draw.io -x -f png -e -b 10 --scale 2 -o docs/ppt/assets/diagrams/data-pipeline.drawio.png docs/ppt/assets/diagrams/data-pipeline.drawio
git add docs/ppt/assets/diagrams/data-pipeline.*
git commit -m "feat: add data analytics pipeline diagram"
```

---

## Task 8: 编写技术详版 Marp Markdown（第 1-8 章节）

**Files:**
- Create: `docs/ppt/technical/technical-slides.md`

- [ ] **Step 1: 创建技术详版幻灯片前半部分**

使用 Write 工具写入 `docs/ppt/technical/technical-slides.md`，内容如下：

```markdown
---
marp: true
theme: default
paginate: true
header: '新能源工业物联网端到端解决方案'
footer: 'Confidential'
style: |
  section {
    font-family: 'PingFang SC', 'Microsoft YaHei', sans-serif;
  }
  h1 { color: #232F3E; }
  h2 { color: #FF9900; }
  .columns { display: flex; gap: 2rem; }
  .col { flex: 1; }
  img { max-width: 100%; }
---

# 新能源工业物联网端到端解决方案

## 基于 AWS IoT & Greengrass 的边缘-云端一体化架构

---

## 行业背景：新能源与储能

- **装机规模**：2025年全国新能源装机突破 15 亿千瓦，风电 + 光伏占比超 40%
- **储能爆发**：新型储能累计装机超 100GW，年增速 > 50%
- **政策驱动**：新能源项目强制配储 10%-20%，独立储能参与电力市场交易
- **市场化**：储能从成本项转为利润中心，需要智能化运营支撑

> 储能是电网的稳定器，风储一体化正在加速创造价值

---

## 行业背景：工业物联网需求

风储一体化场景对工业物联网提出核心需求：

| 需求 | 描述 |
|------|------|
| **实时数据采集** | 风机运行参数、储能 BMS 数据、电网调度信号 |
| **远程监控管理** | 分布式风场 + 储能站统一管理 |
| **远程升级运维** | 边缘软件 OTA 升级，减少现场人工 |
| **跨安全区数据流转** | 生产控制区（一区）与管理信息区（三区）网络隔离 |
| **云端智能分析** | 发电效率优化、储能调度、预测性维护 |

---

## 技术挑战

<div class="columns">
<div class="col">

### 网络隔离
工业现场网络分为安全区（一区/二区/三区），一区完全离线，三区可联网。数据和软件无法直接跨区传输。

### 离线部署
一区设备无法连接云端，软件升级依赖人工携带介质现场操作，耗时数天。

</div>
<div class="col">

### 状态不可见
离线设备的运行状态和部署结果无法上报云端，运维团队无法及时了解现场情况。

### 运维成本高
每次升级需要工程师现场操作，差旅成本高，响应周期长（天级），影响业务效率。

</div>
</div>

---

## 为什么选择 AWS

<div class="columns">
<div class="col">

### AWS IoT 生态

| 服务 | 能力 |
|------|------|
| **IoT Core** | 设备连接、MQTT 路由、规则引擎 |
| **Greengrass** | 边缘运行时、离线自治、组件化 |
| **Thing Shadow** | 设备数字孪生、状态管理 |
| **Lambda** | 无服务器计算 |
| **S3** | 组件制品存储 |
| **EventBridge** | 事件驱动编排 |
| **Kinesis** | 实时数据流 |

</div>
<div class="col">

### Greengrass 核心优势
- **离线自治**：断网后边缘持续运行
- **组件化架构**：独立部署、独立升级
- **本地 IPC**：组件间 pub/sub 通信
- **设备分组**：Thing Group 批量管理
- **安全认证**：X.509 证书 + IAM 策略

</div>
</div>

---

## 端到端架构总览

![端到端架构](../assets/diagrams/e2e-architecture.drawio.png)

---

## 边缘层：三区网关（联网）

<div class="columns">
<div class="col">

### Greengrass Nucleus
- 运行在三区（管理信息区），**可连接互联网**
- 与 AWS IoT Core 保持 MQTT 长连接
- 自动接收云端部署指令，下载组件 artifact

### Transfer Agent 组件
- 监控 `/greengrass/v2/packages/artifacts/` 目录
- 检测到新组件后：
  1. 复制到 staging 目录
  2. chmod 644 解决权限问题
  3. SCP 传输到一区网关

</div>
<div class="col">

### 协议适配
- **Modbus TCP/RTU** — PLC、传感器
- **IEC 104** — 电力自动化设备
- **OPC-UA** — 工业标准统一架构

### 数据处理
- 边缘预处理：数据过滤、聚合、压缩
- 本地缓存：断网时数据不丢失
- MQTT 上报：实时推送到 IoT Core

</div>
</div>

---

## 边缘层：一区网关（离线）

<div class="columns">
<div class="col">

### Greengrass Nucleus（离线模式）
- 运行在一区（生产控制区），**完全无互联网**
- Greengrass 离线自治：断网后持续运行已部署组件
- 无法直接与云端通信

### Deploy Agent 组件
- 监控 `/tmp/incoming/` 目录
- 检测到 .py + recipe 文件后：
  1. 复制 artifact 到本地目录
  2. 执行 `greengrass-cli deployment create --merge`
  3. 写入 status.json（部署结果）

</div>
<div class="col">

### 为什么 Greengrass 能离线运行？

Greengrass 采用 **desired state 模型**：
- 云端下发"期望状态"
- 设备自主执行并报告"实际状态"
- 类似 Kubernetes 的声明式架构

本方案利用 SCP 通道模拟了"期望状态下发"，Deploy Agent 模拟了"本地执行引擎"。

</div>
</div>

---

## 边缘层：数据采集与协议适配

| 协议 | 适用设备 | 特点 |
|------|---------|------|
| **Modbus TCP/RTU** | PLC、传感器、智能电表 | 简单可靠，工业应用最广泛 |
| **IEC 104** | 电力自动化设备、保护装置 | 电力行业标准，支持遥测/遥信/遥控 |
| **OPC-UA** | 新型工业设备、SCADA 系统 | 跨平台、安全性高、语义丰富 |

**Greengrass 组件化适配**：每种协议作为独立 Greengrass 组件部署
- 独立升级：升级 Modbus 组件不影响 IEC 104 组件
- 灵活组合：按现场设备组合部署所需协议组件
- 统一输出：所有协议组件通过本地 IPC 发布标准化数据

---

## 跨区部署机制

![跨区部署流程](../assets/diagrams/cross-zone-deploy.drawio.png)

**端到端耗时约 3.5 分钟**（经实测验证）

---

## 跨区部署：关键设计

| 设计点 | 问题 | 解决方案 |
|--------|------|---------|
| **权限隔离** | Greengrass artifact 文件属 root，SCP 用 ec2-user | staging 目录 + chmod 644 |
| **原子传输** | 需同时传输代码和 recipe | TransferAgent 同时 SCP .py + recipe.yaml |
| **离线 recipe** | Zone1 无 S3 访问 | 生成无 S3 URI 的本地 recipe |
| **幂等部署** | 避免重复部署 | .deployed marker 文件标记已部署 |
| **状态清理** | status.json 权限问题 | chmod 666 + sudo rm -f |

---

## 状态同步机制

![状态同步对比](../assets/diagrams/status-sync.drawio.png)

---

## 状态同步：双方案互补

| | 方案一：云端镜像 | 方案二：真实状态上报 |
|---|---|---|
| **触发方式** | EventBridge 定时（每5分钟） | 部署事件驱动（实时） |
| **数据来源** | 查询 Zone3 组件列表 | Zone1 实际部署结果 |
| **延迟** | ~5 分钟 | ~30-60 秒 |
| **准确度** | 近似（假设 Zone3 = Zone1） | 精确（真实状态） |
| **syncSource** | `mirrored_from_zone3` | `real_inner_zone_report` |
| **适用场景** | 常态监控、基线同步 | 部署确认、精确状态 |

**两种方案共存**：方案一提供基线保障，方案二在有部署事件时提供精确覆盖。
```

- [ ] **Step 2: 验证 Markdown 语法**

在文本编辑器或 Marp 预览中打开确认格式正确。

```bash
wc -l docs/ppt/technical/technical-slides.md
```

Expected: 约 200+ 行

- [ ] **Step 3: Commit**

```bash
git add docs/ppt/technical/technical-slides.md
git commit -m "feat: add technical slides part 1 (sections 1-8)"
```

---

## Task 9: 编写技术详版 Marp Markdown（第 9-16 章节）

**Files:**
- Modify: `docs/ppt/technical/technical-slides.md`（追加内容）

- [ ] **Step 1: 追加云端服务层到总结的幻灯片内容**

使用 Edit 工具在文件末尾追加以下内容：

```markdown

---

## 云端服务层：连接与路由

<div class="columns">
<div class="col">

### IoT Core
- **设备连接**：百万级设备并发接入
- **MQTT 消息路由**：设备到云、云到设备双向通信
- **规则引擎**：SQL 语法过滤 + 转发到 Lambda/Kinesis/S3
- **IoT Rule 示例**：
  ```sql
  SELECT * FROM
  'greengrass/inner-zone/deploy-status'
  ```
  → 触发 Lambda 处理部署状态

</div>
<div class="col">

### Lambda
- **gg-zone-sync**：定时查询 Zone3 组件列表，镜像到 Zone1 Shadow
- **gg-zone-status**：接收真实部署状态，合并更新 Thing Shadow
- 无服务器，按调用付费，零运维

</div>
</div>

---

## 云端服务层：数字孪生与存储

<div class="columns">
<div class="col">

### Thing Shadow（设备数字孪生）
- **reported 状态**：设备上报的实际状态
  ```json
  {
    "reported": {
      "components": {
        "com.example.Component1": {
          "version": "1.1.0",
          "status": "SUCCESS"
        }
      }
    }
  }
  ```
- **desired 状态**：云端下发的期望状态
- 即使设备离线，也可查询最后已知状态

</div>
<div class="col">

### S3（组件制品存储）
- 组件 artifact 版本化存储
- 路径规范：`s3://bucket/component-name/version/artifact`
- 配合 Greengrass 部署自动下载
- 支持版本回滚：保留历史版本

### EventBridge
- 定时触发：每 5 分钟同步状态
- 事件驱动：部署完成触发通知
- 与 Lambda 无缝集成

</div>
</div>

---

## OTA 远程升级

![OTA 升级流程](../assets/diagrams/ota-upgrade.drawio.png)

---

## OTA 远程升级：核心优势

<div class="columns">
<div class="col">

### 零现场干预
- 运维人员在云端一键操作
- 自动跨区分发到所有目标设备
- 无需工程师现场出差

### 版本可控可回滚
- 每个组件独立版本管理
- 部署失败自动回报，可快速回滚
- S3 保留所有历史版本

</div>
<div class="col">

### 组件粒度升级
- 只升级变更的组件，不影响其他组件
- 例：只升级 Modbus 采集组件 v1.0→v1.1
- 业务组件和基础设施组件独立升级

### 灰度发布
- Thing Group 分组：先升级测试组
- 验证通过后再推送到生产组
- 降低升级风险

</div>
</div>

---

## 设备管理平台

<div class="columns">
<div class="col">

### 设备注册与认证
- **X.509 证书**：每台设备唯一身份
- **IoT Core 策略**：精细化权限控制
- 支持批量设备注册与证书轮换

### 设备分组（Thing Group）
- 按区域分组：华北风场、华东风场
- 按类型分组：风机网关、储能网关
- 分组部署：对整组设备统一升级

</div>
<div class="col">

### 数字孪生管理
- Thing Shadow 实时反映设备状态
- 支持查询离线设备的最后已知状态
- desired/reported 状态模型
- API 支持：便于上层应用集成

### 批量操作
- 批量部署组件到设备组
- 批量查询设备状态
- 自动化运维工作流

</div>
</div>

---

## 数据分析管道

![数据分析管道](../assets/diagrams/data-pipeline.drawio.png)

---

## 数据分析：业务价值

| 分析场景 | 数据来源 | 分析方法 | 业务价值 |
|---------|---------|---------|---------|
| **设备健康监测** | 振动、温度、电流 | 阈值告警 + 趋势分析 | 减少非计划停机 |
| **发电效率分析** | 风速、转速、功率曲线 | 偏差分析 + 对标 | 提升发电量 3%-5% |
| **储能调度优化** | 电价、负荷、SOC | AI 经济性配储模型 | 年收益提升 20%-30% |
| **预测性维护** | 历史故障 + 实时数据 | 机器学习预测 | 维护成本降低 30% |
| **智能交易决策** | 市场价格、发电预测 | AI 竞价算法 | 最优竞标率 80% |

---

## 安全与运维

<div class="columns">
<div class="col">

### 网络安全
- **物理隔离**：一区/三区网络完全隔离
- **单向通道**：仅 Zone3 → Zone1 SSH/SCP
- **加密传输**：TLS 1.2+ 端到端加密

### 身份安全
- **X.509 证书**：设备身份认证
- **IAM 最小权限**：每个 Lambda/组件仅获必要权限
- **证书轮换**：支持自动化证书更新

</div>
<div class="col">

### 运维保障
- **组件版本管理**：S3 版本化存储
- **部署状态追溯**：Thing Shadow 记录完整部署历史
- **CloudWatch 监控**：设备连接状态、组件运行健康
- **告警通知**：部署失败、设备离线自动告警

</div>
</div>

---

## 方案核心优势

| 优势 | 描述 | 效果 |
|------|------|------|
| **远程运维** | 云端一键操作，告别人工现场升级 | 运维效率提升 10x |
| **跨安全区** | 自动化打通一区/三区网络隔离 | 部署耗时从天级→分钟级 |
| **端到端可观测** | 从传感器到云端全链路状态可见 | 故障发现时间从小时→秒级 |
| **通用架构** | 适配风电、储能、光伏等多场景 | 一套方案覆盖全业务 |
| **组件化** | 独立部署、独立升级、灵活组合 | 升级影响范围最小化 |
| **弹性扩展** | 云端服务按需伸缩，支持百万设备 | 随业务增长线性扩展 |

---

## 行业案例：金风科技风储智联

### 金风风储智联一体化方案
- **风储 DC 耦合**：共享控制器，毫秒级协调响应，系统效率 > 89%
- **AI 经济性配储**：替代固定 10%-20% 配比，年收益提升 20%-30%
- **智能交易决策**：AI 竞价算法，最优竞标率 80%，响应 < 5 分钟

> 2026 北京国际储能大会（ESIE2026）发布

---

## 行业案例：本方案赋能金风

<div class="columns">
<div class="col">

### 边缘侧
- 风机 PLC 数据采集（Modbus/OPC-UA）
- 储能 BMS 数据采集（IEC 104）
- 一区/三区安全隔离部署
- 采集组件远程 OTA 升级

</div>
<div class="col">

### 云端侧
- IoT Core 接收实时运行数据
- 数据分析管道支撑 AI 配储模型
- 发电效率分析与预测性维护
- 智能交易决策数据支撑

</div>
</div>

**闭环**：边缘数据采集 → 云端 AI 分析 → 配储/交易决策 → 控制指令下发 → 边缘执行

---

## 总结

### 新能源工业物联网端到端解决方案

基于 **AWS IoT & Greengrass** 构建，提供：

1. **端到端数据通道**：从传感器到云端的完整数据链路
2. **远程 OTA 升级**：云端一键发布，零现场干预
3. **跨安全区自动化**：突破一区/三区网络隔离限制
4. **设备数字孪生**：全链路状态实时可见
5. **数据分析平台**：支撑 AI 决策与预测性维护
6. **通用架构**：适配风电、储能、光伏等全场景

---
```

- [ ] **Step 2: 验证完整文件**

```bash
wc -l docs/ppt/technical/technical-slides.md
grep -c "^---$" docs/ppt/technical/technical-slides.md
```

Expected: 约 400+ 行，约 20-22 个 `---` 分页符（对应 20-22 页幻灯片）

- [ ] **Step 3: Commit**

```bash
git add docs/ppt/technical/technical-slides.md
git commit -m "feat: complete technical slides (sections 9-16)"
```

---

## Task 10: 编写业务简版 Marp Markdown

**Files:**
- Create: `docs/ppt/business/business-slides.md`

- [ ] **Step 1: 创建业务简版幻灯片**

使用 Write 工具写入 `docs/ppt/business/business-slides.md`：

```markdown
---
marp: true
theme: default
paginate: true
header: '新能源工业物联网解决方案'
footer: 'Confidential'
style: |
  section {
    font-family: 'PingFang SC', 'Microsoft YaHei', sans-serif;
  }
  h1 { color: #232F3E; font-size: 2.2em; }
  h2 { color: #FF9900; }
  .highlight { background: #FF9900; color: white; padding: 0.2em 0.5em; border-radius: 4px; }
  .big-number { font-size: 3em; color: #FF9900; font-weight: bold; }
  img { max-width: 100%; }
---

# 新能源工业物联网解决方案

## 远程运维 · 智能管控 · 降本增效

---

## 行业趋势

- 新能源装机突破 **15 亿千瓦**，风电 + 光伏占比超 40%
- 新型储能年增速 **> 50%**，累计装机超 100GW
- 新能源项目强制配储，储能从成本项转为**利润中心**
- 分布式风场、储能站遍布全国，**运维管理成本持续攀升**

> 设备越来越多，越来越分散，运维却越来越难

---

## 您面临的挑战

| 痛点 | 现状 |
|------|------|
| 现场运维成本高 | 每次升级需工程师出差，差旅 + 人工成本高昂 |
| 响应速度慢 | 从发现问题到现场处理，周期以**天**计算 |
| 设备状态不可见 | 分散在各地的设备，无法实时了解运行情况 |
| 软件升级靠人工 | 携带 U 盘现场操作，效率低、易出错 |
| 数据价值未释放 | 海量运行数据沉睡在现场，无法支撑决策 |

---

## 我们的方案

![方案架构](../assets/diagrams/e2e-architecture-simple.drawio.png)

---

## 核心能力一：远程升级

### 云端一键，自动到达

- 在云端管理平台一键发布新版本软件
- 自动分发到所有边缘设备，**零现场干预**
- 版本可控可回滚，出问题随时退回
- 支持灰度发布：先小范围验证，再全量推送

<br/>

| 传统方式 | 本方案 |
|---------|--------|
| 工程师出差现场升级 | 云端一键远程升级 |
| 每站耗时 1-2 天 | **分钟级**完成 |
| 一次只能升一站 | 批量并行升级 |

---

## 核心能力二：实时监控

### 全局可见，秒级响应

- 所有设备状态**实时可见**：在线/离线、运行参数、告警信息
- 设备"数字孪生"：即使设备暂时离线，也能查看最后已知状态
- 异常自动告警：设备故障、通信中断秒级通知
- 统一监控大屏：一目了然掌握全局

---

## 核心能力三：设备管理

### 统一管理，批量操作

- **设备注册**：新设备上线自动注册，安全认证
- **分组管理**：按区域、类型灵活分组（华北风场、储能站...）
- **批量部署**：对整组设备统一配置和升级
- **生命周期**：从上线到退役，全生命周期管理

---

## 核心能力四：数据洞察

### 数据驱动，智能决策

| 分析场景 | 业务价值 |
|---------|---------|
| 设备健康监测 | 减少非计划停机 |
| 发电效率分析 | 提升发电量 **3%-5%** |
| 储能调度优化 | 年收益提升 **20%-30%** |
| 预测性维护 | 维护成本降低 **30%** |
| 智能交易决策 | 最优竞标率 **80%** |

---

## 方案优势

| | 传统方式 | 本方案 |
|---|---------|--------|
| **运维模式** | 现场人工 | 远程智能 |
| **升级周期** | 天级 | **分钟级** |
| **故障响应** | 小时级 | **秒级** |
| **出差频率** | 频繁 | 减少 **70%+** |
| **设备可见性** | 盲区多 | **全局可见** |
| **数据利用** | 沉睡现场 | **云端分析** |
| **扩展能力** | 线性增人 | **弹性扩展** |

---

## 行业案例：金风科技风储智联

### 金风风储智联一体化方案
- 风储 DC 耦合 + AI 经济性配储 + 智能交易决策
- 系统效率 > **89%**，年收益提升 **20%-30%**

### 本方案赋能
- 边缘数据采集 → 云端 AI 分析 → 配储/交易决策闭环
- 远程 OTA 升级支撑快速迭代
- 设备状态实时可见，运维效率提升 **10 倍**

---

## 总结

### 一套方案，覆盖全场景

- **远程运维**：告别人工现场升级
- **实时监控**：全局设备状态可见
- **智能分析**：数据驱动业务决策
- **通用架构**：风电、储能、光伏全适配

**适合所有需要远程管理分布式工业设备的场景**

---
```

- [ ] **Step 2: 验证幻灯片页数**

```bash
grep -c "^---$" docs/ppt/business/business-slides.md
```

Expected: 约 12 个 `---` 分页符（对应 12 页幻灯片）

- [ ] **Step 3: Commit**

```bash
git add docs/ppt/business/business-slides.md
git commit -m "feat: add business simplified slides"
```

---

## Task 11: 生成技术详版 PPTX

**Files:**
- Create: `docs/ppt/technical/technical-slides.pptx`

- [ ] **Step 1: 使用 document-skills:pptx skill 生成 PPTX**

调用 `document-skills:pptx` skill，基于 `docs/ppt/technical/technical-slides.md` 的内容生成 PPTX。

提示词：
> 读取 docs/ppt/technical/technical-slides.md，将其内容转换为 PPTX 演示文稿。每个 --- 分隔的 section 是一张幻灯片。保持所有表格、代码块、分栏布局。嵌入 docs/ppt/assets/diagrams/ 目录下的 PNG 图片。标题使用深蓝色 (#232F3E)，强调色使用 AWS 橙色 (#FF9900)。中文字体使用 PingFang SC 或 Microsoft YaHei。输出到 docs/ppt/technical/technical-slides.pptx。

- [ ] **Step 2: 验证 PPTX 生成**

```bash
ls -la docs/ppt/technical/technical-slides.pptx
file docs/ppt/technical/technical-slides.pptx
```

Expected: Microsoft PowerPoint 文件，非零大小

- [ ] **Step 3: Commit**

```bash
git add docs/ppt/technical/technical-slides.pptx
git commit -m "feat: generate technical PPTX presentation"
```

---

## Task 12: 生成业务简版 PPTX

**Files:**
- Create: `docs/ppt/business/business-slides.pptx`

- [ ] **Step 1: 使用 document-skills:pptx skill 生成 PPTX**

调用 `document-skills:pptx` skill，基于 `docs/ppt/business/business-slides.md` 的内容生成 PPTX。

提示词：
> 读取 docs/ppt/business/business-slides.md，将其内容转换为 PPTX 演示文稿。每个 --- 分隔的 section 是一张幻灯片。保持所有表格布局。嵌入 docs/ppt/assets/diagrams/e2e-architecture-simple.drawio.png。标题深蓝色 (#232F3E)，强调色 AWS 橙色 (#FF9900)。大号数字使用橙色突出显示。中文字体 PingFang SC / Microsoft YaHei。输出到 docs/ppt/business/business-slides.pptx。

- [ ] **Step 2: 验证 PPTX 生成**

```bash
ls -la docs/ppt/business/business-slides.pptx
file docs/ppt/business/business-slides.pptx
```

Expected: Microsoft PowerPoint 文件，非零大小

- [ ] **Step 3: Commit**

```bash
git add docs/ppt/business/business-slides.pptx
git commit -m "feat: generate business PPTX presentation"
```

---

## Task 13: 最终验证与清理

- [ ] **Step 1: 验证所有文件已生成**

```bash
echo "=== Diagrams ===" && ls -la docs/ppt/assets/diagrams/ && echo "=== Technical ===" && ls -la docs/ppt/technical/ && echo "=== Business ===" && ls -la docs/ppt/business/
```

Expected:
- 6 个 .drawio 文件 + 6 个 .drawio.png 文件
- technical-slides.md + technical-slides.pptx
- business-slides.md + business-slides.pptx

- [ ] **Step 2: 验证所有图片可正确显示**

用 `open` 命令逐个打开 PNG 图片确认内容正确：

```bash
open docs/ppt/assets/diagrams/e2e-architecture.drawio.png
open docs/ppt/assets/diagrams/e2e-architecture-simple.drawio.png
open docs/ppt/assets/diagrams/cross-zone-deploy.drawio.png
open docs/ppt/assets/diagrams/status-sync.drawio.png
open docs/ppt/assets/diagrams/ota-upgrade.drawio.png
open docs/ppt/assets/diagrams/data-pipeline.drawio.png
```

- [ ] **Step 3: 打开 PPTX 验证**

```bash
open docs/ppt/technical/technical-slides.pptx
open docs/ppt/business/business-slides.pptx
```

- [ ] **Step 4: 最终 Commit**

```bash
git add -A docs/ppt/
git commit -m "feat: complete IoT solution PPT (technical + business versions)"
```
