# Schema Graph 可靠性验证（本地）

## 代码和数据边界

`StructuredForeignKeyReader` 使用 JDBC `DatabaseMetaData.getImportedKeys`，以 Catalog、Schema、来源表、约束名、目标表分组，并按 `KEY_SEQ` 排列字段对。Schema 初始化把结构化约束放进表 Document 的 `foreignKeyConstraints`；旧 `foreignKey` 字符串保留。图构建优先使用结构化约束。旧文档同一对表若有多个字段对，拒绝从它们推断关联边；单字段对继续兼容。H2 内存数据库测试实际创建一条复合外键和一条独立外键，读取后经 JSON 元数据往返，再构图得到两条不同边。此验证不代表 MySQL、PostgreSQL 等驱动都已通过。

补充召回合并当前 Agent 授权候选后重新扩图，并覆盖 `SCHEMA_GRAPH_PATHS`。补召回计数仍为最多一次。图异常退回授权候选；整体 Schema 超字符预算则明确终止。缓存尚未引入，每个请求使用独立 `Prepared` 图；邻接表和边列表不可变，但其 Document 引用仍由上游持有，因此暂不跨请求共享。数据源元数据重新初始化后下一请求重建。

## 算法复杂度

当前搜索是**有界简单路径枚举**，不是只保存一个 visited 集合的普通 BFS。每个队列项保存整条表路径和外键边；扩展时复制列表，并在路径中线性检查是否重复。建图成本约 `O(V+E)`；若弹出/排队候选上限为 `B`、最大跳数为 `L`、最大度为 `D`，搜索上界约 `O(B·D·L)`，队列及路径空间约 `O(B·L)`，另加图的 `O(V+E)`。实际还有 `maxPaths` 上限。多个目标表从首个候选分别搜索，探索额度在整次请求共享；三表以上先为每个目标争取一条路径，两表时保留多条候选。搜索截断会受候选顺序影响，不能把输出当作全局最优路径。邻接边按表、约束和字段稳定排序。

## 内存算法基准

命令：在 `data-agent-management` 运行 `mvn -o -q -Dspotless.skip=true -Dmaven.repo.local=<既有离线缓存> -DargLine=-javaagent:<既有 Mockito jar> -Dtest=SchemaGraphBenchmarkTest test`。数据为合成表文档，先预热 10 次，再测 20 次，单位微秒；仅测内存建图和搜索，不含数据库元数据读取、向量召回、Embedding、LLM、SSE。原始输出在 `target/surefire-reports/TEST-com.alibaba.cloud.ai.dataagent.service.schema.SchemaGraphBenchmarkTest.xml`，可重复运行但会随 JVM 和机器负载波动。

| 表数 | 每表最多外键数 | 建图 P50/P95 μs | 搜索 P50/P95 μs |
|---:|---:|---:|---:|
| 25 | 1 | 170 / 396 | 83 / 121 |
| 25 | 4 | 401 / 1236 | 244 / 427 |
| 100 | 1 | 545 / 648 | 89 / 155 |
| 100 | 4 | 1274 / 2136 | 177 / 466 |
| 500 | 1 | 1606 / 2120 | 98 / 315 |
| 500 | 4 | 4144 / 5433 | 237 / 422 |
| 1000 | 1 | 2074 / 3765 | 119 / 235 |
| 1000 | 4 | 5379 / 6235 | 128 / 234 |

四线程、预热 8 次后每配置 40 请求、每请求重建一次图：25 表密度 1/4 分别约 20159/4579 请求每秒；1000 表密度 1/4 分别约 1749/615 请求每秒。这是短时合成压测，不代表服务吞吐。元数据服务读取耗时和真实并发负载尚未测量，因此**不能**据此认定缓存有收益；目前保留请求内构建，优先避免授权复用和旧图失效风险。

## 回归与真实检索状态

针对 11 个相关测试类运行 Maven `test`，Surefire 共 55 项通过，0 失败、0 错误，包含 H2 外键读取、补召回扩图、Schema 图算法、SQL 安全子图及 HTTP/SSE 测试。受控节点测试固定第一次召回表，不是模型效果实验。

本机当前没有 Docker 命令；隔离的 25 表 PostgreSQL fixture 未运行，也没有给其建立独立 SimpleVectorStore 索引。原 6 表索引保持不变。A/B/C/D 四组真实 Embedding 检索、完整路径命中率与 SQL 正确率均未获得，不能填入提升数字。下一步应先启动隔离测试库、独立执行参考 SQL 核对 Golden Dataset，再估算 25 表索引的 Embedding 调用量与费用后进行小规模验证。
