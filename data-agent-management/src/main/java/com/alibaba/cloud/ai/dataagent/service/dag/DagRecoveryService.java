package com.alibaba.cloud.ai.dataagent.service.dag;

import com.alibaba.cloud.ai.dataagent.service.datasource.AgentDatasourceService;
import com.alibaba.cloud.ai.dataagent.service.datasource.DatasourceService;
import com.alibaba.cloud.ai.dataagent.connector.accessor.AccessorFactory;
import com.alibaba.cloud.ai.dataagent.service.sql.SqlSafetyPolicy;
import java.time.Duration;
import java.util.HashSet;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

/** Internal recovery entry. A public endpoint needs a trusted user identity first. */
@Service
@RequiredArgsConstructor
public final class DagRecoveryService {

	private final DagRunStore store;
	private final DagExecutor executor;
	private final AgentDatasourceService agentDatasourceService;
	private final DatasourceService datasourceService;
	private final AccessorFactory accessorFactory;
	private final SqlSafetyPolicy safety;

	private final DagCancellationRegistry cancellations;

	@Autowired(required = false)
	private com.alibaba.cloud.ai.dataagent.service.sql.AgentColumnPolicyService columnPolicyService;

	@Autowired(required = false)
	private com.alibaba.cloud.ai.dataagent.service.schema.SchemaService schemaService;

	@Autowired(required = false)
	private com.alibaba.cloud.ai.dataagent.service.nl2sql.Nl2SqlService nl2SqlService;

	@Value("${spring.ai.alibaba.data-agent.dag.sql-local-repair-enabled:false}")
	private boolean sqlLocalRepairEnabled;

	@Value("${spring.ai.alibaba.data-agent.dag.max-sql-repair-model-calls:12}")
	private int maxSqlRepairModelCalls = 12;

	@Autowired(required = false)
	private DagIdentityProvider identityProvider;

	@Value("${spring.ai.alibaba.data-agent.dag.persistence-enabled:false}")
	private boolean enabled;

	@Value("${spring.ai.alibaba.data-agent.dag.max-parallel-per-request:2}")
	private int parallelLimit;

	@Value("${spring.ai.alibaba.data-agent.dag.request-timeout-ms:60000}")
	private long timeoutMillis;

	@Value("${spring.ai.alibaba.data-agent.dag.max-result-characters:64000}")
	private int maxResultCharacters;

	DagExecutor.Result resume(String runId, String ownerKey, long agentId, String verifiedDataVersion)
			throws InterruptedException {
		if (!enabled) throw new IllegalStateException("DAG persistence is disabled");
		var active = agentDatasourceService.getCurrentAgentDatasource(agentId);
		if (active == null || active.getDatasourceId() == null || active.getDatasource() == null
				|| active.getSelectTables() == null || active.getSelectTables().isEmpty()) {
			throw new SecurityException("No active authorized datasource");
		}
		var columnScope = columnPolicyService == null
				? com.alibaba.cloud.ai.dataagent.service.sql.ColumnAccessScope.disabled()
				: columnPolicyService.scope(active);
		var scope = new DagRunStore.Scope(ownerKey, Long.toString(agentId), active.getDatasourceId().toString(),
				columnScope.authorizationTokens(new HashSet<>(active.getSelectTables())), verifiedDataVersion);
		var lease = store.resume(runId, scope, Duration.ofMillis(timeoutMillis + 30_000));
		var config = datasourceService.getDbConfig(active.getDatasource());
		if (config == null) throw new IllegalStateException("DAG datasource configuration is missing");
		var accessor = accessorFactory.getAccessorByDbConfig(config);
		AtomicBoolean cancelled = cancellations.register(runId, store, scope);
		try {
			var authorizationTokens = columnScope.authorizationTokens(new HashSet<>(active.getSelectTables()));
			java.util.function.BooleanSupplier authorizationStillValid = () -> {
				var fresh = agentDatasourceService.getCurrentAgentDatasource(agentId);
				if (fresh == null || !active.getDatasourceId().equals(fresh.getDatasourceId())
						|| fresh.getSelectTables() == null) return false;
				var freshColumns = columnPolicyService == null
						? com.alibaba.cloud.ai.dataagent.service.sql.ColumnAccessScope.disabled()
						: columnPolicyService.scope(fresh);
				return authorizationTokens.equals(freshColumns.authorizationTokens(new HashSet<>(fresh.getSelectTables())));
			};
			DagBusinessTasks.SqlRepairer repairer = null;
			if (sqlLocalRepairEnabled && nl2SqlService != null && schemaService != null) {
				var selected = active.getSelectTables().stream()
						.map(com.alibaba.cloud.ai.dataagent.service.sql.ColumnAccessScope::normalize)
						.collect(java.util.stream.Collectors.toSet());
				var tables = columnScope.filterTables(schemaService.getTableDocuments(active.getDatasourceId(),
						active.getSelectTables()).stream()
						.filter(doc -> selected.contains(com.alibaba.cloud.ai.dataagent.service.sql.ColumnAccessScope.normalize(
								String.valueOf(doc.getMetadata().getOrDefault("name", "")))))
						.toList());
				var columns = columnScope.filterColumns(schemaService.getColumnDocumentsByTableName(
						active.getDatasourceId(), active.getSelectTables()).stream()
						.filter(doc -> selected.contains(com.alibaba.cloud.ai.dataagent.service.sql.ColumnAccessScope.normalize(
								String.valueOf(doc.getMetadata().getOrDefault("tableName", "")))))
						.toList());
				var schema = new com.alibaba.cloud.ai.dataagent.dto.schema.SchemaDTO();
				schemaService.buildSchemaFromDocuments(Long.toString(agentId), columns, tables, schema);
				repairer = DagSqlRepairFactory.create(nl2SqlService, columnScope.filterSchema(schema), "", "",
						config.getDialectType(), timeoutMillis);
			}
			var result = executor.execute(lease.tasks(), DagPlanAdapter.ALLOWED_TYPES,
					DagBusinessTasks.handler(config, accessor, new HashSet<>(active.getSelectTables()), safety,
						columnScope, repairer, cancelled,
						() -> store.tryAcquireModelCall(lease, maxSqlRepairModelCalls), authorizationStillValid),
					parallelLimit, timeoutMillis, maxResultCharacters, cancelled,
					lease.reusableOutputs(), store.listener(lease));
			if (!cancelled.get()) {
				store.finish(lease, result.status().values().stream()
						.allMatch(status -> status == DagExecutor.Status.SUCCEEDED));
			}
			return result;
		}
		finally {
			cancellations.unregister(runId, cancelled);
		}
	}

	Map<String, Object> status(String runId, DagRunStore.Scope verifiedScope) {
		return store.status(runId, verifiedScope);
	}

	boolean cancel(String runId, DagRunStore.Scope verifiedScope) {
		return cancellations.cancel(runId, verifiedScope) || store.cancel(runId, verifiedScope);
	}

	public DagExecutor.Result resumeForCurrentUser(String runId, long agentId, String verifiedDataVersion)
			throws InterruptedException {
		return resume(runId, verifiedIdentity(agentId), agentId, verifiedDataVersion);
	}

	public Map<String, Object> statusForCurrentUser(String runId, long agentId) {
		return status(runId, currentScope(agentId));
	}

	public boolean cancelForCurrentUser(String runId, long agentId) {
		return cancel(runId, currentScope(agentId));
	}

	private DagRunStore.Scope currentScope(long agentId) {
		String owner = verifiedIdentity(agentId);
		var active = agentDatasourceService.getCurrentAgentDatasource(agentId);
		if (active == null || active.getDatasourceId() == null || active.getSelectTables() == null
				|| active.getSelectTables().isEmpty()) throw new SecurityException("No active authorized datasource");
		var columnScope = columnPolicyService == null
				? com.alibaba.cloud.ai.dataagent.service.sql.ColumnAccessScope.disabled()
				: columnPolicyService.scope(active);
		return new DagRunStore.Scope(owner, Long.toString(agentId), active.getDatasourceId().toString(),
				columnScope.authorizationTokens(new HashSet<>(active.getSelectTables())), null);
	}

	private String verifiedIdentity(long agentId) {
		if (identityProvider == null) throw new SecurityException("Trusted user authentication is unavailable");
		var identity = identityProvider.currentIdentity();
		if (identity == null || identity.userId() == null || identity.userId().isBlank()
				|| !Long.toString(agentId).equals(identity.agentId())) {
			throw new SecurityException("Authenticated user has no access to this Agent");
		}
		return "user:" + identity.userId();
	}
}
