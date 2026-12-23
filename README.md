# DataAgent

面向复杂数据分析场景的 Agent 执行引擎与可视化平台。

本项目基于 **Spring AI Alibaba DataAgent** 进行二次开发，围绕复杂多表查询场景，对 Schema 检索、任务执行、SQL 治理与执行可视化链路进行了扩展。

主要解决以下问题：

- 语义检索能够召回目标表，但可能遗漏 JOIN 所需的中间关联表
- 复杂分析任务顺序执行耗时较长，失败后整条链路重新执行成本较高
- LLM 生成 SQL 存在越权访问、Schema 不匹配及重复修复问题
- Agent 执行过程缺乏直观的节点状态、依赖关系及耗时展示

## Tech Stack

### Backend

- Java 17
- Spring Boot
- Spring AI Alibaba Graph
- MySQL
- PostgreSQL
- Druid
- OpenTelemetry

### Frontend

- Vue 3
- TypeScript
- SSE

### Engineering

- Docker / Docker Compose

---

## Architecture

```text
                    User Query
                        │
                        ▼
                 ┌─────────────┐
                 │   Planner   │
                 └──────┬──────┘
                        │
                        ▼
               ┌─────────────────┐
               │ Schema Retrieval │
               │ BM25 + Vector    │
               │      + RRF       │
               └────────┬────────┘
                        │
                        ▼
               ┌─────────────────┐
               │  Schema Graph   │
               │  bounded BFS    │
               └────────┬────────┘
                        │
                        ▼
                 ┌─────────────┐
                 │  DAG Plan   │
                 └──────┬──────┘
                        │
             ┌──────────┴──────────┐
             ▼                     ▼
        DAG Node A             DAG Node B
             │                     │
             └──────────┬──────────┘
                        ▼
                 ┌─────────────┐
                 │ SQL Generate│
                 └──────┬──────┘
                        ▼
              ┌───────────────────┐
              │ SQL Governance    │
              │ AST / Permission  │
              └─────────┬─────────┘
                        │
                 failure│
              ┌─────────▼─────────┐
              │ Schema Feedback   │
              │ + Local Repair    │
              └─────────┬─────────┘
                        │
                        ▼
                 SQL Execution
                        │
                        ▼
                 SSE / Vue 3 UI
```

---

# Core Features

## 1. Schema Graph Enhanced Retrieval

传统语义检索在复杂多表查询中可能只命中业务目标表，而遗漏 JOIN 所需的中间关联表。

项目在原有 Schema 检索链路上增加：

**BM25 + Vector Retrieval → RRF → Schema Graph → Bounded BFS**

主要实现：

- BM25 与向量双路召回
- RRF 融合候选 Schema
- 基于 JDBC 外键元数据构建 Schema Graph
- 从目标表进行有界多跳路径搜索
- 自动补全 JOIN 所需的中间关联表
- 区分复合外键与独立外键
- 根据上下文预算裁剪冗余 Schema

在千表合成数据测试中，Schema Graph 内存建图 P95 约 **6.2 ms**。

---

## 2. Dependency-Aware DAG Execution

针对复杂分析任务顺序执行的问题，将原有执行计划扩展为显式依赖 DAG。

```text
              ┌── Revenue ──┐
Query ────────┤              ├── YoY Analysis
              └── Cost ─────┘
                       │
                       └──────► Ranking
```

主要实现：

- Planner 生成显式节点依赖
- DAG 合法性校验
- 拓扑依赖驱动调度
- 有界线程池并行执行无依赖节点
- 等价查询节点合并与公共结果复用
- 节点级执行状态持久化
- 已完成节点跳过
- 失败节点局部恢复
- 执行轮次校验，避免旧执行结果覆盖新状态

---

## 3. SQL Governance & Self-Repair

LLM 生成 SQL 在真实数据分析场景中可能出现：

```text
Unknown table
Unknown column
Permission denied
Transient database error
```

因此在 SQL 执行链路中增加治理与反馈机制。

### SQL Authorization

基于 **Druid AST** 对 SQL 进行结构化解析，并执行：

- 表级授权
- 列级授权
- JOIN / 聚合 / 子查询 / UNION 校验
- 部分字段授权场景下限制 `SELECT *`
- 不支持的 SQL 结构拒绝执行

### Failure Classification

根据：

```text
SQLState
+
Vendor Error Code
```

区分 Schema 错误、瞬时数据库错误等异常类型。

### Schema Feedback

当检测到表或字段不存在时：

```text
SQL Failure
     │
     ▼
Authorized Metadata Check
     │
     ▼
Targeted Schema Recall
     │
     ▼
Schema Graph Path Completion
     │
     ▼
Failed DAG Node Repair
```

同时通过 SQL 指纹去重与请求级调用预算限制无效重复修复。

---

## 4. Real-time Execution Visualization

前端基于 **Vue 3 + SSE** 展示 Agent 实时执行状态，包括：

- DAG 节点依赖关系
- 并行执行分支
- 节点运行状态
- 节点执行耗时
- 节点失败及修复状态

通过：

```text
session
+
execution round
+
event sequence
```

过滤迟到或过期事件，避免旧事件覆盖当前执行状态。

后端使用 **OpenTelemetry** 传递跨线程 Trace Context，用于追踪异步 DAG 执行链路。

---

# Reliability & Safety

| Capability | Implementation |
|---|---|
| Schema Retrieval | BM25 + Vector + RRF |
| Relationship Completion | Schema Graph + Bounded BFS |
| Task Scheduling | Dependency-aware DAG |
| Failure Recovery | Node-level Persistence & Repair |
| SQL Authorization | Druid AST |
| Schema Recovery | Targeted Recall + Graph Completion |
| Duplicate Repair Control | SQL Fingerprint |
| Retry Control | Request-level Budget |
| Streaming | SSE |
| Observability | OpenTelemetry |

---

# Evaluation

目前针对核心链路进行了离线及故障场景验证：

| Test | Result |
|---|---:|
| Schema Recall@5 | 60% → 100%（10 个离线问题） |
| Dangerous SQL Blocking | 12 / 12 |
| Valid SQL Execution | 8 / 8 |
| Graph Fault Recovery | 20 / 20 |
| 1000-table Schema Graph Build P95 | ≈ 6.2 ms |

> 测试结果用于验证当前测试数据集与环境下的实现，不代表生产环境性能。

---

# Project Structure

> 以下目录请根据仓库实际结构补充，避免 README 与源码不一致。

```text
DataAgent/
├── backend/
├── frontend/
├── ...
└── README.md
```

---

# Getting Started

## Requirements

- JDK 17
- Node.js
- MySQL
- PostgreSQL
- Docker（可选）

## Configuration

请通过环境变量或本地配置文件配置数据库、模型服务等信息。

**不要将 API Key、数据库密码等敏感信息提交至 Git 仓库。**

```text
DASHSCOPE_API_KEY=your_api_key
DB_USERNAME=your_username
DB_PASSWORD=your_password
```

## Run

> 根据仓库实际启动方式补充后端、前端及 Docker Compose 命令。

---

# Development Background

本项目基于 Spring AI Alibaba DataAgent 进行二次开发。

二次开发主要集中于：

1. Schema Graph 与复杂多表关联补全
2. DAG 调度、并行执行与节点级故障恢复
3. SQL 权限治理与 Schema 反馈修复
4. Agent 执行拓扑实时可视化与可观测性

上游项目的原始实现及版权归原作者所有；本仓库在原项目 License 允许范围内进行学习与扩展开发。

---

# License

本项目涉及上游 Spring AI Alibaba DataAgent 代码时，请遵循其原始开源许可证及相关版权声明。
Upstream: https://github.com/spring-ai-alibaba/DataAgent (Apache License 2.0). See LICENSE for the original license.

