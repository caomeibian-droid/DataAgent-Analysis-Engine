> Historical / Phase 2：本节记录早期设计。当前能力请参阅 [验收记录](FINAL_ACCEPTANCE.md) 和 [Schema Graph 实现](SCHEMA_GRAPH_IMPLEMENTATION.md)。

# 动态 DAG 执行引擎第一轮研发记录

## 原有架构与接入边界

原 `PlannerNode` 生成 `Plan.execution_plan` 列表；`PlanExecutorNode` 按 `PLAN_CURRENT_STEP` 每次选择一个 `SQL_GENERATE_NODE`、`PYTHON_GENERATE_NODE` 或报告节点。SQL/Python 执行后回到 `PLAN_EXECUTOR_NODE`，原流程是顺序计划。`StateGraph` 提供异步节点包装、路由和 Checkpoint，但原应用未把计划步骤表示为依赖图，也没有公共子任务结果共享调度。SQL 结果存入 Graph State 的 `SQL_EXECUTE_NODE_OUTPUT`，并推进步骤编号；直接让多个旧节点并行写这些键会覆盖。

本轮采用独立受控 DAG JSON 结构，包含 `task_id`、`depends_on`、`input_refs`、`output_key`；没有修改旧 `ExecutionStep` DTO，避免默认关闭时改变 Planner 的模型输出格式。功能开关 `spring.ai.alibaba.data-agent.dag.enabled` 默认 `false`。只在开关开启、非仅 NL2SQL、Graph State 提供受控 `DAG_PLAN_INPUT` 时，由 `PlannerNode → PlanExecutorNode → DagExecutionNode → END`。旧无依赖计划仍沿原顺序边执行。当前 HTTP `/stream/search` 没有公开输入 `DAG_PLAN_INPUT`；它是内部 Graph State 注入入口，模型自动生成 DAG 和用户端提交接口尚未开发。

`DagPlanValidator` 在提交任务前检查 ID、结果键、依赖、直接结果引用、循环、类型、最多 32 节点、最多 12 层。`DagExecutor` 使用全局固定 4 工作线程、64 排队容量；单请求默认最多 2 个并行任务、60 秒总超时、每任务结果最多 64000 字符。请求协调线程独占状态表、依赖计数、就绪队列及输出表；工作线程只读取不可变输入并返回字符串。前置节点失败后递归跳过下游，独立分支继续。取消或超时会取消未完成 Future，迟到结果不写回 Graph State。执行完成后才一次性写 `FINAL_ANSWER`；这不是分布式 Exactly Once，也没有逐任务 Checkpoint 恢复。

当前受控任务类型为 `DAG_SQL_QUERY` 和 `DAG_COMBINE`。SQL 查询在每次 JDBC 调用前复用现有 Druid AST `SqlSafetyPolicy`、Agent 活动数据源的 `selectTables`、原 `Accessor → SqlExecutor` 链，受原查询超时和最大行数限制。`DAG_COMBINE` 把明确引用的上游结果组合成 JSON，不负责 LLM 报告或任意 Python 运行。已有 SQL/Python 生成、语义校验和重试节点仍走旧路径；DAG 的 SQL 只接受受控计划中的明确 SQL，不宣称已并行化模型生成与 Python 分析。

## 示例结构化计划

```json
{
  "thought_process": "比较本期和上期销售",
  "execution_plan": [
    {"step":1,"task_id":"current","tool_to_use":"DAG_SQL_QUERY","depends_on":[],"output_key":"currentSales","input_refs":{},"tool_parameters":{"sql_query":"SELECT SUM(order_amount) FROM orders WHERE placed_at >= '2026-01-01' AND placed_at < '2027-01-01'"}},
    {"step":2,"task_id":"previous","tool_to_use":"DAG_SQL_QUERY","depends_on":[],"output_key":"previousSales","input_refs":{},"tool_parameters":{"sql_query":"SELECT SUM(order_amount) FROM orders WHERE placed_at >= '2025-01-01' AND placed_at < '2026-01-01'"}},
    {"step":3,"task_id":"report","tool_to_use":"DAG_COMBINE","depends_on":["current","previous"],"output_key":"reportOutput","input_refs":{"current":"currentSales","previous":"previousSales"},"tool_parameters":{"instruction":"combine"}}
  ]
}
```

计划内容只是受控输入示例，具体表必须存在且处于当前 Agent 授权范围，才能执行。下一轮可增加结构化同比、排名、占比计算任务，并明确数值、分母为零及地区对齐语义；不能把当前 `DAG_COMBINE` 说成已计算这些指标。

## 测试与受控性能

`DagExecutorTest` 用 CountDownLatch 验证独立并行、双上游同时完成只释放一次、取消后迟到结果不覆盖、不同请求隔离；还测试菱形共享、失败跳过、节点数/深度/类型/引用校验和结果大小限制。`DagExecutionNodeTest` 用隔离 H2 真正执行两条授权 SQL，经 `SqlExecutor` 得到订单数 2、用户数 1；危险 DELETE 在 JDBC 前被拒绝。`DagPlannerNodeTest` 验证受控计划不调用模型；原 `PlanExecutorNodeTest` 验证兼容与路由。

`DagPerformanceTest` 用每任务 30 ms 的**模拟延迟**比较同一张四节点图在并发度 1/2/4 下的总耗时、最大并发、执行次数、重复次数和失败次数。结果仅用于调度器验证，不代表 LLM、数据库或真实经营报告性能。原始输出位于 `data-agent-management/target/surefire-reports/TEST-com.alibaba.cloud.ai.dataagent.service.dag.DagPerformanceTest.xml`。

| 图形 | 串行 1 线程 | 并发 2 线程 | 并发 4 线程 | 观测最大并发 |
|---|---:|---:|---:|---:|
| 线性 | 139 ms | 140 ms | 143 ms | 1 |
| 四项独立 | 126 ms | 76 ms | 32 ms | 4 |
| 菱形 | 142 ms | 94 ms | 108 ms | 2 |
| 一个上游、三个下游 | 141 ms | 95 ms | 77 ms | 3 |

每次均执行 4 个任务，重复调度 0、失败 0。每配置仅一次预热和一次计时，数字有明显调度抖动，不据此宣称统计意义或生产收益。原 PlannerNodeTest 的一项断言要求 Prompt 包含格式完全相同的 JSON；实际 Prompt 已包含上版计划和指令，但渲染后的空白格式不同。本轮将断言改为检查 `<previous_plan>`、计划字段和指令，未改 Planner 业务逻辑。本轮 16 个相关测试类共 **85 项通过、0 失败**，不是全仓库测试。

## 尚未完成

- 当前 Graph Checkpoint 仅保存任务结束后的 Graph State；进程中断会重跑整个受控 DAG，尚无持久任务级幂等与恢复。
- 未把模型 Prompt、解析器升级为自动规划依赖；内部受控入口尚未通过公开 HTTP 接口提供。
- Python 分析节点仍为旧顺序执行。结果合并目前不计算同比、排名、占比，也不产生 LLM 报告。
- 并发 SQL 可能增加数据库连接池与模型额度压力；当前 DAG 查询不调用模型，需按数据源能力进一步限制连接数并测负载。
