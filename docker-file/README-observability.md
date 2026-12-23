# Container deployment and metrics

Docker is not required for normal local development. This Compose file uses isolated named volumes for the management MySQL database, the 25-table commerce fixture and uploads. It does not mount a local H2 database or SimpleVectorStore snapshot.

1. Copy `.env.example` to `.env` in this directory. Supply distinct private database passwords and a Grafana administrator password; provide an API key only if model-backed requests are needed. Keep `.env` outside Git.
2. From the repository root, run `mvn -pl data-agent-management -am -DskipTests -Dspotless.skip=true package` and `cd data-agent-frontend-nuxt && pnpm install --frozen-lockfile && pnpm generate`. The Docker builds copy these local artifacts. Then run `docker compose --env-file .env -f compose.observability.yml config` from this directory to validate interpolation.
3. Run `docker compose -p dataagent-final --env-file .env -f compose.observability.yml up --build -d`.
4. Open `http://127.0.0.1:3000`. The Java API listens on `http://127.0.0.1:8065`. Check `docker compose --env-file .env -f compose.observability.yml ps` for health.
5. For optional monitoring, run `docker compose -p dataagent-final --env-file .env -f compose.observability.yml --profile monitoring up -d`. Grafana listens on `http://127.0.0.1:3300`; its administrator password comes from the private `.env`. Prometheus is not published on the host.

Stop only this stack with `docker compose -p dataagent-final --env-file .env -f compose.observability.yml --profile monitoring stop`. Restart with the same command and `start` in place of `stop`. Do not use `down -v` unless intentionally discarding the isolated experiment volumes.

The management database initializes `schema.sql`, `data.sql`, `dag-run-migration.sql` and `agent-column-policy-migration.sql` on a **new** volume. Existing volumes are not migrated automatically; apply and verify migrations separately before enabling persistence. `dag-sql-repair-migration.sql` is for older databases without the `model_calls` column and must not be applied to a new volume after `dag-run-migration.sql`.

The commerce fixture initializes from `experiments/schema-retrieval/sql` only on a new volume. Configure the Agent's datasource URL as `jdbc:postgresql://commerce-db:5432/commerce_lab` through the existing UI after starting the stack. The experiment database is not the management database.

Actuator publishes only health and Prometheus metrics on port 8066. Compose binds that port to the internal network only. Outside Compose the default management bind address is `127.0.0.1`; do not publish it through the frontend proxy. The Compose stack disables the optional Elasticsearch health indicator because this profile uses SimpleVectorStore. Langfuse/OTLP remains optional and uses the existing `LANGFUSE_*` configuration. Metrics have bounded labels and contain no SQL, prompt, run ID or credentials. Traces may contain node identifiers and, in the existing Langfuse integration, request content; only enable export to a trusted account.

This Compose configuration has not been run on machines without Docker. Static validation does not prove that database initialization, image build, or container health succeeds.
