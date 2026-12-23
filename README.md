# DataAgent 分析执行引擎

基于 [Spring AI Alibaba DataAgent](https://github.com/spring-ai-alibaba/DataAgent) 的个人二次开发项目，面向复杂数据分析，扩展 Schema 关联检索、DAG 调度、SQL 治理与实时执行展示。

## 技术栈

Java 17、Spring Boot、Spring AI Alibaba Graph、Druid、MySQL、PostgreSQL、Vue 3、Nuxt、TypeScript、SSE、OpenTelemetry。

## 主要能力

- Schema Graph 在授权范围内补全多跳 JOIN 路径，支持复合外键和上下文预算。
- DAG 校验依赖并使用有界线程池调度，合并严格等价查询，支持节点级持久化与恢复。
- SQL AST 校验表和列权限，分类处理执行错误，限制修复次数和模型调用预算。
- 前端通过 SSE 展示节点状态、依赖和修复过程。
- 提供隔离的 25 表电商实验数据、测试及可选 Prometheus/Grafana 配置。

## 目录

```text
.
├── data-agent-management/      Java 后端与测试
├── data-agent-frontend-nuxt/   Nuxt 前端
├── docker-file/               容器部署与监控配置
├── docs/                      设计及验收记录
├── experiments/               电商数据与检索实验
├── tools/                     本地开发工具
└── pom.xml                    Maven 项目入口
```

## 本地运行

需要 JDK 17、Maven、Node.js 24 和 pnpm 11。模型调用需要配置可用的模型服务。请勿提交密码或 API Key。

```bash
mvn -pl data-agent-management -am -DskipTests -Dspotless.skip=true package
cd data-agent-frontend-nuxt
pnpm install --frozen-lockfile
pnpm dev
```

容器部署需要 Docker Desktop。先完成后端打包，再在前端目录运行 `pnpm generate`。将 `docker-file/.env.example` 复制为本地 `.env` 并填写独立密码。详细步骤见 [部署说明](docker-file/README-observability.md)。

## 验证

```bash
mvn -pl data-agent-management -am -Dspotless.skip=true -Dtest=SchemaGraphExpanderTest,DagBusinessComparisonTest,DagSqlLocalRepairTest -Dsurefire.failIfNoSpecifiedTests=false test
```

受控测试使用 H2 或模拟任务。真实模型闭环及监控抓取的验证范围见 [验收记录](docs/FINAL_ACCEPTANCE.md)。

## 来源与许可证

上游代码版权归原作者所有。项目保留 [Apache License 2.0](LICENSE) 和原始版权声明。
