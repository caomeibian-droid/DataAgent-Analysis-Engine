# Local deployment acceptance (2026-12-22)

## Scope and observed state

Compose project `dataagent-final` uses its own named volumes. The management MySQL, 25-business-table PostgreSQL fixture, Java backend and Nuxt frontend started successfully. The commerce database also contains `schema_documents` (26 physical tables total). `orders` has 3 fixture rows. Management database initialized the `dag_run`, `dag_task_run` and `agent_column_policy` tables. After restarting both database containers, their data remained available. Backend and both databases reported healthy; backend `/v3/api-docs` and frontend `/agent/new` returned HTTP 200. The frontend image was built from the generated Nuxt static output, and the backend image from the locally built JAR. The initially failing Nginx upstream resolution, IPv6-only management endpoint health probe and optional Elasticsearch health indicator were corrected in this deployment profile.

Prometheus and Grafana image pulls were still in progress at the time of this record. Actuator `/actuator/prometheus` returned `jvm_memory_used_bytes` inside the backend container. This is **not** evidence of successful Prometheus scraping. No paid model call was made: a reusable DashScope API key was not found in the current environment or adjacent development directories, and the fresh management database has no model configuration. Consequently, the natural-language-to-DAG-to-report path is unverified in this isolated stack.

## Controlled comparisons

The focused Maven command `mvn -o -q -Dspotless.skip=true -Dtest=SchemaGraphExpanderTest,SchemaGraphBenchmarkTest,DagBusinessComparisonTest,DagPerformanceTest,DagSqlLocalRepairTest test` passed 30 tests (0 failures). `DagBusinessComparisonTest` uses actual in-memory H2 queries and controlled tasks. One printed repetition reported: sequential 3 SQL calls / 23 ms / peak 1; parallel 3 / 12 ms / peak 2; parallel with strict deduplication 2 / 6 ms / peak 2, with identical report assertions. These small timing samples are diagnostic only. `DagPerformanceTest` uses simulated task delay: independent four-task graph at concurrency 1/2/4 printed 165/62/45 ms, with zero duplicate dispatches and failures. These figures are **not** model or production performance. Schema Graph tests are controlled in-memory algorithms; they do not establish real Embedding recall improvement. SQL repair tests use controlled responses; no real-model repair success rate was measured.

## Reproduction

From the repository root, build the JAR and Nuxt static output as described in `docker-file/README-observability.md`. Then, from `docker-file`, run `docker compose -p dataagent-final --env-file .env -f compose.observability.yml --profile monitoring up -d --no-build`. Check with the same prefix and `ps`. Stop with `stop`; restart with `start`. Never use `down -v` unless the isolated test volumes should be discarded. The private `.env` is Git-ignored; no passwords or API keys are recorded here.
