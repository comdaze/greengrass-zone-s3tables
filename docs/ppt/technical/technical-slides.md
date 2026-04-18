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
