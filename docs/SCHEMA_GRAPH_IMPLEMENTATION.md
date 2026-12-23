# Schema Graph 业务接入记录

## 范围

开发目录 `DataAgent-schema-graph`，分支 `codex/schema-graph-phase1`。本轮复用原有授权 Schema 检索和 SimpleVectorStore，不调用模型或外部 API。开关 `spring.ai.alibaba.data-agent.vector-store.enable-schema-graph` 默认为 `false`。

## 实现

`SchemaRecallNode` 在首次表召回并按活动数据源 `selectTables` 过滤后，用 `SchemaService.getTableDocuments(datasourceId, allowedTables)` 读取该数据源完整授权表文档，交给 `SchemaGraphExpander.expand`。它从文档 `foreignKey` 元数据建每次请求独立的邻接表；边同时可双向遍历，`from` 和 `to` 保留真实外键方向及字段对。有界 BFS 搜索候选表之间的路径，限制跳数、候选路径、探索状态、新增表和估算字符数。补入表后重新获取这些表的列文档，并将路径摘要写入 Graph State 的 `SCHEMA_GRAPH_PATHS`。`TableRelationNode` 将授权路径候选交给已有联合 LLM 评估，图算法自身不宣称最短路径就是业务正确路径。

示例受控输入：首次候选 `users, products`；授权语料中有 `orders.user_id=users.id`、`order_items.order_id=orders.id`、`order_items.sku_id=skus.id`、`skus.product_id=products.id`。输出增加 `orders, order_items, skus`，路径四跳。此为固定召回的节点测试，**不是**真实 Embedding Recall 或最终 SQL 正确率。

无授权配置拒绝扩图；不可达、搜索超限、预算不足、构图异常时保留原候选。图在请求内重建，避免跨 Agent 缓存污染；向量文档更新需要沿用现有数据源初始化流程，否则图仍基于旧元数据。日志记录扩展前后表和路径，不记录密钥。预算用字符长度估算，不是真实 Token。

## 现有限制

本轮补充 `StructuredForeignKeyReader`，通过 JDBC `DatabaseMetaData.getImportedKeys` 获取约束名、Catalog、Schema、表及有序字段对，存入表文档 `foreignKeyConstraints`。图按完整约束建边，支持同表多约束和复合字段。旧文档若同一对表出现多个字段对，无法判断它们是一条复合约束还是多条独立约束，因此拒绝以这些字段建路径；单一字段对沿用旧行为。补充召回成功合并表后也重新扩图，并将旧路径摘要清空后覆盖。缺少物理外键的业务关系仍不会凭空建边。非默认大小写敏感标识符、跨 Catalog 的授权模型及真实模型召回仍待单独验证。

## 验证

运行命令：在 `data-agent-management` 目录用现有离线 Maven 缓存执行 `mvn -o -q -Dspotless.skip=true -Dmaven.repo.local=<已有缓存> -DargLine=-javaagent:<缓存内 mockito-core-5.14.2.jar> -Dtest=SchemaGraphExpanderTest,StructuredForeignKeyReaderTest,SchemaRecallNodeTest,SupplementalSchemaRecallNodeTest,TableRelationNodeTest,SchemaGraphBenchmarkTest test`。`mvn test` 的默认 Spotless 插件在离线缓存缺少 google-java-format 1.28.0 时无法启动，故本次显式跳过格式插件。图算法测试覆盖四跳、双路径、循环、授权、不连通、预算、搜索上限、并发隔离；H2 测试读取真实复合与并行外键；SchemaRecallNode 与 SupplementalSchemaRecallNode 测试覆盖开关及重新扩图。最终测试数见 Surefire 报告。
