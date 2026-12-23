# Graph SQL 安全拒绝与重试集成验证

日期：2026-11-18。仅新增测试和验证记录，未修改业务源码。

## 实际源码路径

主 Java 根目录：data-agent-management/src/main/java/com/alibaba/cloud/ai/dataagent。

- config/DataAgentConfiguration.java:281-287 注册 SQL 生成、语义检查和执行条件边。
- workflow/dispatcher/SemanticConsistenceDispatcher.java:30-44（真实拼写 Consistence）：读取 SEMANTIC_CONSISTENCY_NODE_OUTPUT，false 返回 SQL_GENERATE_NODE，true 返回 SQL_EXECUTE_NODE。
- workflow/dispatcher/SqlGenerateDispatcher.java:46 起：SQL_GENERATE_OUTPUT 为 StateGraph.END 时结束，否则进入 SEMANTIC_CONSISTENCY_NODE。
- workflow/node/SqlGenerateNode.java:71-83：计数达到 properties.getMaxSqlRetryCount() 后，不调用生成服务，写 END 和计数 0。
- workflow/node/SemanticConsistencyNode.java:82-104：解析及表范围检查失败时提前返回，跳过 performSemanticConsistency。
- workflow/node/SqlExecuteNode.java:97 起：读取 SQL/Agent 配置并执行；成功保存 SQL_RESULT_LIST_MEMORY、步骤结果，推进 PLAN_CURRENT_STEP，重置生成计数。
- workflow/dispatcher/SQLExecutorDispatcher.java：失败返回生成节点，成功返回 PLAN_EXECUTOR_NODE。

## 测试组成与边界

新增 integration/SqlSafetyGraphIntegrationTest.java，真正构造 StateGraph、compile、invoke；三个业务 Node 和三个 Dispatcher 均真实运行，条件映射复用生产源码关系。流式状态更新由 Graph 框架处理，不手工驱动路由。

入口设在 SQL_GENERATE_NODE；PLAN_EXECUTOR_NODE 是明确的空节点测试边界，随后 END，不是真实计划执行器。因此是 SQL 安全子图集成测试，不是完整应用 Graph、HTTP 或真实模型闭环。

Nl2SqlService 使用固定响应替身；AgentDatasourceService、DatabaseUtil 使用测试配置替身。Accessor 边界使用测试适配，通过真实 SqlExecutor 和 JDBC 查询 UUID 隔离的 H2 内存数据库。没有生产库、网络或真实模型调用。

H2 设置 DATABASE_TO_LOWER=true;MODE=MySQL。创建 product_db.orders 两条记录和确实存在但不在白名单内的 product_db.secrets。白名单仅 orders。

## 拒绝场景

固定输出 SELECT * FROM product_db.secrets，上限设为 3。

节点序列：SQL_GENERATE_NODE -> SEMANTIC_CONSISTENCY_NODE -> SQL_GENERATE_NODE -> SEMANTIC_CONSISTENCY_NODE -> SQL_GENERATE_NODE -> SEMANTIC_CONSISTENCY_NODE -> SQL_GENERATE_NODE -> END。

生成节点入口计数 [0,1,2,3]，模型生成服务调用 3 次；语义结果 [false,false,false]。最后一次进入生成节点只执行上限处理。

断言拒绝原因和失败 SQL 传入后续生成请求；语义模型零调用，执行节点未经过，DatabaseUtil/Accessor 零调用，JDBC 计数 0。最终 SQL_GENERATE_OUTPUT=END，SQL_GENERATE_COUNT=0，PLAN_CURRENT_STEP=1；拒绝原因仍保留 semanticFail=true。测试设置框架最大迭代 30 和 JUnit 超时 30 秒，实际由业务上限正常结束，不是触发迭代/超时保护。

## 合法对照

固定输出 SELECT COUNT(*) AS total FROM product_db.ORDERS，固定语义响应 passed=true。

SQL_GENERATE_NODE -> SEMANTIC_CONSISTENCY_NODE -> SQL_EXECUTE_NODE -> PLAN_EXECUTOR_NODE（测试边界） -> END。

生成 1 次、语义服务 1 次、JDBC 1 次。结果严格断言 [{total="2"}]；PLAN_CURRENT_STEP=2；生成计数重置为 0。IS_ONLY_NL2SQL=true，图表模型没有调用。

## 未覆盖

未启动完整 Spring 上下文、Controller、GraphService、真实计划执行器、RAG、Checkpoint；未验证真实 LLM 输出质量。Agent 配置装载和连接工厂使用测试边界，真实 JDBC/结果转换使用生产 SqlExecutor。未覆盖切换数据源竞态、并发会话、执行失败重试、默认上限10次和其他数据库。此测试不证明所有绕过 Graph 的入口均受到保护。

## 日志

- docs/audit-logs/graph-safety-integration.log：首轮两个子图测试通过。
- docs/audit-logs/graph-safety-integration-regression.log：补强断言后的子图及原有回归测试。
