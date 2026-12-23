# DataAgent Analysis Engine

An independent extension of [Spring AI Alibaba DataAgent](https://github.com/spring-ai-alibaba/DataAgent) for complex data analysis, adding schema relationship retrieval, DAG scheduling, SQL governance, and live execution visualization.

## Technology Stack

Java 17, Spring Boot, Spring AI Alibaba Graph, Druid, MySQL, PostgreSQL, Vue 3, Nuxt, TypeScript, SSE, and OpenTelemetry.

## Features

- Schema Graph completes multi-hop JOIN paths within the authorized scope, with support for composite foreign keys and context budgets.
- DAG scheduling validates dependencies, uses a bounded thread pool, merges strictly equivalent queries, and supports node-level persistence and recovery.
- SQL AST validation checks table and column permissions, classifies execution errors, and limits repair attempts and model calls.
- The frontend displays node status, dependencies, and repair progress through SSE.
- The repository includes an isolated 25-table commerce dataset, tests, and optional Prometheus/Grafana configuration.

## Project Structure

```text
.
├── data-agent-management/      Java backend and tests
├── data-agent-frontend-nuxt/   Nuxt frontend
├── docker-file/               Container deployment and monitoring configuration
├── docs/                      Design and validation records
├── experiments/               Commerce data and retrieval experiments
├── tools/                     Local development tools
└── pom.xml                    Maven project entry point
```

## Local Setup

JDK 17, Maven, Node.js 24, and pnpm 11 are required. Model calls require a configured model service. Keep passwords and API keys out of Git.

```bash
mvn -pl data-agent-management -am -DskipTests -Dspotless.skip=true package
cd data-agent-frontend-nuxt
pnpm install --frozen-lockfile
pnpm dev
```

Container deployment requires Docker Desktop. Build the backend JAR and run `pnpm generate` in the frontend directory. Copy `docker-file/.env.example` to a local `.env` in the same directory and supply independent passwords. See the [deployment guide](docker-file/README-observability.md) for details.

## Validation

```bash
mvn -pl data-agent-management -am -Dspotless.skip=true -Dtest=SchemaGraphExpanderTest,DagBusinessComparisonTest,DagSqlLocalRepairTest -Dsurefire.failIfNoSpecifiedTests=false test
```

Controlled tests use H2 or simulated tasks. See the [validation record](docs/FINAL_ACCEPTANCE.md) for the scope of model and monitoring verification.

## Attribution and License

Copyright in the upstream code belongs to its original authors. The project retains the [Apache License 2.0](LICENSE) and original copyright notices.
