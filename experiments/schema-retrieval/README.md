# 电商 Schema 检索实验

此目录与原有业务库隔离。`docker-compose.yml` 只把 PostgreSQL + pgvector 绑定在 `127.0.0.1:55432`，内存上限 768 MiB、CPU 上限 1.5 核。它不会修改 DataAgent 原有 MySQL/H2 数据。

## 当前完成状态

- 25 张业务表、主外键、约束和索引：`sql/01_schema.sql`。
- 小型固定样例：`sql/02_seed.sql`。张三常住上海但第一笔订单收货北京；李四常住北京但订单收货上海。450 元下单、440 元实付、40 元退款，因此净收款是 400 元。
- 固定种子 `20261208` 的可选扩容脚本：`generate_extra_data.py`。默认不会运行，避免改变固定题目的参考结果。
- 30 题 Golden Dataset：`golden/questions.jsonl`，开发和保留集各 15 题。25 题有参考 SQL 和预期结果，5 题应澄清或拒绝。标准结果目前是人工推导，尚未在 PostgreSQL 上独立执行复核，因此不得用于宣称 SQL 正确率。
- `verify_dataset.py` 只检查题目结构和授权/参考 SQL 一致性，不调用模型。

## 运行

```powershell
python experiments/schema-retrieval/verify_dataset.py
pwsh -File experiments/schema-retrieval/run-experiment.ps1 -StopAfterDatabaseCheck
```

运行 Docker 前可以在当前终端设置 `EXPERIMENT_DB_PASSWORD`。不要把密码写入 Git。`run-experiment.ps1` 仅初始化隔离数据库和检查表数量，不调用收费 API，也不执行虚构的向量评测。

## 下一步真实基线所需条件

1. 可用的 Docker Engine（本次机器未检测到 Docker 命令）。
2. 复用原开发环境已经配置的百炼 `qwen3.7-text-embedding`，固定模型版本和向量维数。旧版 6 表索引已存在，但新 25 表实验库尚未初始化向量。无需安装 Ollama 或本地模型。
3. 用同一模型给所有表文档生成实际向量并写入 `schema_documents.embedding`，再在 A/B/C/D/E 策略下记录每题真实返回表和延迟。当前表的 `embedding` 为 NULL，绝不能用它宣称 pgvector 已参与检索。
4. 对 25 条参考 SQL 在新建实验库里独立执行并与 `expectedResult` 比较，修正不一致处，再冻结保留集。正式批量 Embedding 前先统计待嵌入文本量和模型计费规则，限定预算。

现有项目的 `SchemaServiceImpl` 可选使用授权表 BM25 + 向量 RRF，默认关闭；pgvector 尚未接入 DataAgent 的 Spring AI `VectorStore` Bean。数据库、向量库、模型三件事必须同时到位才算真实混合检索闭环。
