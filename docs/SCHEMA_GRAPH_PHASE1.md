# Schema Graph 第一阶段研发记录

## 唯一工作区

`C:\Users\36006\Documents\ChatGPT\agent项目\DataAgent-schema-graph`，分支 `codex/schema-graph-phase1`，起点上游 SHA `27e7baa85db868a7364a977031f8f705d5988f1c`。原版 `DataAgent` 和 `DataAgent-audit` 未修改。`source-audit/spring-ai-alibaba-DataAgent-27e7baa` 没有 Git 元数据；本轮把其中源文件复制到新 worktree 并暂存，形成可审查的上游差异。源文件对照：上游 735 个、二开 818 个，二开多 83 个、缺 0 个。实际 Git 暂存为 78 个文件差异（包含修改、增加及原目录的审计材料）。未提交 Git commit，也未放入密钥。

## 实现与事实

实验库和 30 题数据集见 `experiments/schema-retrieval/`。已有个人二开包含授权表 BM25 + 原向量检索 + RRF，开关 `enable-schema-hybrid-search=false`。这一功能已在旧目录通过离线构造排名回归，但该排名由测试预设，不能报告为真实 Embedding 提升。原有 Schema 外键补表仅从已召回文档的关系扩展，无法保证 `users → orders → order_items → skus → products` 的全路径。尚未实现完整 Schema Graph 算法，本阶段先实测真实漏表频率和补表成本。

## 真实运行结果

本轮运行 `python experiments/schema-retrieval/verify_dataset.py` 成功：30 题，dev 15、holdout 15，参考 SQL 25 条。此项是**结构检查**，不验证 SQL 执行值。Docker、`psql` 本机不可用；因此 PostgreSQL fixture、pgvector 和 A/B/C/D/E 真实检索均**未运行**。后续沿用已有百炼 Embedding，无需安装 Ollama。不引用旧离线 60%→100% 数据作为真实检索基线。

## 为什么先建数据集

如果只拿“订单表共有多少条”测试，扩大 TopK、外键补表和图搜索都会显得有效，却无法发现收货地与常住地混淆、支付与下单金额混淆。固定 30 题让策略在同一问题、授权和数据库上比较。保留集不按题写规则，防止只记住测试答案。

例：张三住上海，但其订单 1 收货北京。查询“上海常住客户购买商品”走 `regions → users → orders → order_items → skus → products`；查询“上海收货订单商品”走 `regions → addresses → orders → ...`。外键就是这几张表之间有约束的连接列，JOIN 路径是从问题中的业务对象走到目标指标的关系链。最短路径只说明表之间连得近，不说明“上海”指哪一种地区。

表结构 Embedding 的基本流程：把表名、字段、注释组成文本，送入同一版本的本地 Embedding 模型，得到固定维数向量，写入 `schema_documents.embedding`；pgvector 用向量距离取语义接近的表。BM25 按词频与稀有度排序，更擅长明确表名、业务词；它容易漏同义说法。向量能找语义近义，但可能把“收货地”和“常住地”混为一类。RRF 只用两路排名融合，不需要把两种分数校准；两路都错时它也会错。

中文简化伪代码：

```text
对每道题：先限制 Agent 授权表
分别跑向量、BM25、RRF，记录初次表集合和检索耗时
再跑现有外键补表与最多一次定向补召回，记录最终表集合
用人工核对的必需表、路径和独立 SQL 结果评估
按 dev/holdout 分开统计 Recall@3/5/10、完整路径命中、无关表数和 P50/P95
```

向量索引只解决候选排序，不解决业务语义歧义；外键不完整时应使用明确维护的逻辑关系或要求澄清。若默认 TopK 下多跳漏表并不常见，扩大 TopK 或现有补表比完整 Schema Graph 更简单。只有多跳漏表真实反复出现且上下文成本明显升高，才值得实施受授权约束的有界图路径搜索。下一阶段需先补齐隔离数据库运行条件，随后复用既有百炼 Embedding，再做该判断。

## 已有百炼配置复核（后续补充）

原目录 `.local-runtime/dataagent.mv.db` 存模型配置，未复制到新 worktree；该数据库和旁边的 `snapshot.sql` 含密钥，必须留在 Git 之外。快照的活动模型记录为 `qwen3.8-flash`（Chat）及 `qwen3.7-text-embedding`（Embedding）。原 `data-agent-management/vectorstore/vectorstore.json` 已复制到新 worktree 的同一相对路径，包含 29 个向量文档，维数 1024。旧索引对应旧数据源，不能代表新 25 表的检索结果。

源码链路：`AiModelRegistry.getEmbeddingModel()` 从活动模型配置创建 `OpenAiEmbeddingModel`；`DataAgentConfiguration.embeddingModel()` 暴露动态 `EmbeddingModel` Bean；`MetadataAwareSimpleVectorStore` 使用该 Bean；`SchemaServiceImpl.getTableDocumentsByDatasource()` 调用 `AgentVectorStoreServiceImpl.similaritySearch()`，最终落到 `VectorStore.similaritySearch()`。因此模型参与 Schema 查询是源码确认，当前新 worktree 的实际调用仍待隔离连通性测试。

现有 `SimpleVectorStore` 将向量序列化为本地 JSON，六表小数据更简单、无额外数据库，足够先验证默认配置下漏表问题。pgvector 适合表文档规模大、并发高、需要持久共享索引和数据库侧过滤时；迁移需要重新写入新 25 表向量并核对维数、过滤和排序，现阶段没有证据表明值得切换。用户已授权小规模 API 连通性测试；批量实验须先估算请求数、文本 Token 和费用，保留实际用量记录。
