# DataAgent engineering upgrade report

Date: 2026-12-08

Target source snapshot: `27e7baa85db868a7364a977031f8f705d5988f1c` plus the existing local SQL-safety, SSE and schema-supplement changes. The source-audit directory is not a Git worktree, so preservation was verified by editing only the files listed below.

## Implemented

### Authorized Schema BM25 + vector RRF

`Bm25SchemaRetriever` adds a dependency-free BM25 ranker. `SchemaServiceImpl#getAuthorizedTableDocuments` loads the lexical corpus only from the Agent's configured `selectTables`, runs the existing vector retrieval, and fuses the two rankings through the existing `RrfFusionStrategy`. `SchemaRecallNode` discovers this optional capability while retaining compatibility with the original `SchemaService` contract. It is disabled by default and enabled with:

```yaml
spring:
  ai:
    alibaba:
      data-agent:
        vector-store:
          enable-schema-hybrid-search: true
```

The repository already had an Elasticsearch keyword + vector RRF implementation. This change does not duplicate it; it provides a small authorized-corpus path for Schema retrieval. PostgreSQL pgvector was not enabled because no reachable pgvector instance, initialized index or Spring AI pgvector starter was present. A real reranker was not retained because no reranker model/configuration was available to produce evidence that it improves this dataset.

### SQL AST safety evidence

The existing local upgrade remains in both `SemanticConsistencyNode` and the final `SqlExecuteNode` boundary. The Golden test exercises parsing failure, non-SELECT statements, multi-statements, cross-schema access, unauthorized tables, nested unauthorized access, CTE rejection and legal JOIN/subquery/UNION cases.

Table-level authorization is real. A true column-level authorization policy is not claimed: `AgentDatasource` stores `selectTables` but has no configured column permission set. Deriving columns from ordinary metadata would describe database structure, not establish authorization. A database read-only account was also not created because that changes external database users/privileges and no isolated PostgreSQL/MySQL administration context was supplied.

### Real Graph checkpoint fault injection

The evaluation compiles an actual `StateGraph` with `MemorySaver`, places an `interruptBefore` boundary after an expensive-node counter, then resumes through the same `threadId`. Twenty isolated trials verify that the downstream node completes and the already checkpointed expensive node is not called again. No real LLM is invoked, so no Token reduction is claimed.

### Golden Dataset quality gate

`EngineeringGoldenDatasetTest` is deterministic and offline. It emits `target/golden-dataset/engineering-metrics.json`; the fixed retrieval cases live in `docs/golden-dataset/schema-retrieval.json`. The test covers retrieval quality/latency, AST safety quality/latency and compiled-Graph recovery. It deliberately does not pretend to measure LLM SQL-generation correctness.

## Measured results

| Metric | Baseline | Upgrade | Scope |
|---|---:|---:|---|
| Schema Recall@5 | 60.0% | 100.0% | 10-case fixed offline corpus with deterministic captured vector rankings |
| Retrieval P95 | 9.3 us | 262.8 us | 1,000 warmed in-process samples; excludes embedding/network/vector DB |
| Dangerous SQL blocking | - | 100.0% (12/12) | Golden AST cases |
| Legal SQL false reject | - | 0.0% (0/8) | Golden AST cases |
| AST validation P95 | - | 431.3 us | 2,000 warmed in-process validations |
| Checkpoint recovery | from-start comparison | 100.0% (20/20) | compiled Graph + MemorySaver + interrupt boundary |
| Repeated completed-node calls | 20 | 0 | counter-based fault injection, not real LLM billing |
| SQL execution correctness | not measured | not measured | requires identical real-model A/B runs; no value fabricated |
| Recovery Token reduction | not measured | not measured | no real model used |

The retrieval quality gain is fixture-specific and must not be represented as a production pgvector result. It also adds about 0.25 ms P95 of local ranking work in this small fixture.

## Verification

From `data-agent-management`:

```powershell
mvn --% -Dmaven.repo.local=C:\Users\36006\DOCUME~1\ChatGPT\AGENT~1\SOURCE~1\SPRING~1\.audit-m2 compiler:compile compiler:testCompile -DskipTests
mvn --% -Dmaven.repo.local=C:\Users\36006\DOCUME~1\ChatGPT\AGENT~1\SOURCE~1\SPRING~1\.audit-m2 -Dtest=EngineeringGoldenDatasetTest surefire:test
mvn --% -Dmaven.repo.local=C:\Users\36006\DOCUME~1\ChatGPT\AGENT~1\SOURCE~1\SPRING~1\.audit-m2 -DargLine=-javaagent:C:\Users\36006\DOCUME~1\ChatGPT\AGENT~1\SOURCE~1\SPRING~1\.audit-m2\org\mockito\mockito-core\5.14.2\mockito-core-5.14.2.jar -Dtest=SchemaServiceImplTest,SchemaRecallNodeTest,SqlSafetyPolicyTest,SqlUtilSafetyValidationTest,SqlSafetyGraphIntegrationTest,EngineeringGoldenDatasetTest surefire:test
```

Observed: compilation succeeded; Golden tests 3/3 passed; targeted regression 56/56 passed. An earlier direct run without the Mockito javaagent failed at test infrastructure initialization, not assertions. `DataAgentConfigurationTest` was stopped after more than two minutes without output and is not reported as passed.

## Modified files

- `data-agent-management/src/main/java/com/alibaba/cloud/ai/dataagent/service/schema/Bm25SchemaRetriever.java`
- `data-agent-management/src/main/java/com/alibaba/cloud/ai/dataagent/service/schema/AuthorizedSchemaRetrieval.java`
- `data-agent-management/src/main/java/com/alibaba/cloud/ai/dataagent/service/schema/SchemaServiceImpl.java`
- `data-agent-management/src/main/java/com/alibaba/cloud/ai/dataagent/workflow/node/SchemaRecallNode.java`
- `data-agent-management/src/main/java/com/alibaba/cloud/ai/dataagent/properties/DataAgentProperties.java`
- `data-agent-management/src/test/java/com/alibaba/cloud/ai/dataagent/evaluation/EngineeringGoldenDatasetTest.java`
- `docs/golden-dataset/schema-retrieval.json`
- `docs/ENGINEERING_UPGRADE_REPORT.md`

## Resume-safe wording

1. Added an authorization-aware BM25 + vector RRF Schema retrieval path to Spring AI Alibaba DataAgent; on a reproducible 10-case offline Golden Dataset, Recall@5 increased from 60% to 100% while local retrieval P95 increased from 9.3 us to 262.8 us.
2. Built a Druid AST SQL safety boundary at semantic validation and pre-JDBC execution; a 20-case automated set blocked 12/12 dangerous SQL statements with 0/8 legal-query false rejects and 431.3 us P95 validation latency.
3. Verified checkpoint recovery with a compiled Spring AI Alibaba StateGraph, MemorySaver and fault injection; 20/20 interrupted runs resumed successfully with zero repeated calls to the checkpointed expensive node.
4. Established a deterministic Golden Dataset gate covering retrieval, SQL security and Graph recovery, emitting machine-readable JSON metrics and passing 56 targeted regression tests.
