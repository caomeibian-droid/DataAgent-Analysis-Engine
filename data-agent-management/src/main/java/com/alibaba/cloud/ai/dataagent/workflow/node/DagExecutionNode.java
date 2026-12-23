package com.alibaba.cloud.ai.dataagent.workflow.node;

import com.alibaba.cloud.ai.dataagent.bo.DbConfigBO;
import com.alibaba.cloud.ai.dataagent.connector.accessor.Accessor;
import com.alibaba.cloud.ai.dataagent.connector.accessor.AccessorFactory;
import com.alibaba.cloud.ai.dataagent.entity.AgentDatasource;
import com.alibaba.cloud.ai.dataagent.service.dag.DagExecutor;
import com.alibaba.cloud.ai.dataagent.service.dag.DagPlanAdapter;
import com.alibaba.cloud.ai.dataagent.service.dag.DagQueryDeduplicator;
import com.alibaba.cloud.ai.dataagent.service.dag.DagRunStore;
import com.alibaba.cloud.ai.dataagent.service.dag.DagBusinessTasks;
import com.alibaba.cloud.ai.dataagent.service.dag.DagCancellationRegistry;
import com.alibaba.cloud.ai.dataagent.service.datasource.AgentDatasourceService;
import com.alibaba.cloud.ai.dataagent.service.datasource.DatasourceService;
import com.alibaba.cloud.ai.dataagent.service.sql.SqlSafetyPolicy;
import com.alibaba.cloud.ai.dataagent.service.nl2sql.Nl2SqlService;
import com.alibaba.cloud.ai.dataagent.service.dag.DagSqlRepairFactory;
import com.alibaba.cloud.ai.dataagent.service.dag.DagExecutionEventStream;
import com.alibaba.cloud.ai.dataagent.service.dag.DagTask;
import com.alibaba.cloud.ai.dataagent.service.dag.DagObservability;
import com.alibaba.cloud.ai.dataagent.service.sql.SqlFailureClassifier;
import com.alibaba.cloud.ai.dataagent.dto.schema.SchemaDTO;
import com.alibaba.cloud.ai.dataagent.util.ChatResponseUtil;
import com.alibaba.cloud.ai.dataagent.util.FluxUtil;
import com.alibaba.cloud.ai.dataagent.util.JsonUtil;
import com.alibaba.cloud.ai.dataagent.util.StateUtil;
import com.alibaba.cloud.ai.graph.GraphResponse;
import com.alibaba.cloud.ai.graph.OverAllState;
import com.alibaba.cloud.ai.graph.action.NodeAction;
import com.alibaba.cloud.ai.graph.streaming.StreamingOutput;
import java.util.HashSet;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.ai.chat.model.ChatResponse;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;

import static com.alibaba.cloud.ai.dataagent.constant.Constant.*;

/** Controlled explicit DAG path. Workers receive immutable inputs and never touch Graph State. */
@Component
@RequiredArgsConstructor
public class DagExecutionNode implements NodeAction {

	private final DagExecutor executor;

	private final AgentDatasourceService agentDatasourceService;

	private final DatasourceService datasourceService;

	private final AccessorFactory accessorFactory;

	private final SqlSafetyPolicy sqlSafetyPolicy;

	@Autowired(required = false)
	private com.alibaba.cloud.ai.dataagent.service.sql.AgentColumnPolicyService columnPolicyService;

	@Autowired(required = false)
	private Nl2SqlService nl2SqlService;

	@Autowired(required = false)
	private DagRunStore dagRunStore;

	@Autowired(required = false)
	private DagCancellationRegistry cancellationRegistry;

	@Autowired(required = false)
	private DagExecutionEventStream dagEventStream;

	@Autowired(required = false)
	private DagObservability dagObservability;

	@Value("${spring.ai.alibaba.data-agent.dag.max-parallel-per-request:2}")
	private int maxParallelPerRequest = 2;

	@Value("${spring.ai.alibaba.data-agent.dag.request-timeout-ms:60000}")
	private long requestTimeoutMillis = 60_000;

	@Value("${spring.ai.alibaba.data-agent.dag.max-result-characters:64000}")
	private int maxResultCharacters = 64_000;

	@Value("${spring.ai.alibaba.data-agent.dag.deduplicate-queries:false}")
	private boolean deduplicateQueries;

	@Value("${spring.ai.alibaba.data-agent.dag.persistence-enabled:false}")
	private boolean persistenceEnabled;

	@Value("${spring.ai.alibaba.data-agent.dag.sql-local-repair-enabled:false}")
	private boolean sqlLocalRepairEnabled;

	@Value("${spring.ai.alibaba.data-agent.dag.max-sql-repair-model-calls:12}")
	private int maxSqlRepairModelCalls = 12;

	@Override
	public Map<String, Object> apply(OverAllState state) {
		String message;
		boolean success = false;
		int mergedCount = 0;
		String eventRunId = StateUtil.getStringValue(state, TRACE_THREAD_ID, "");
		long eventVersion = 1;
		String registeredRunId = null;
		AtomicBoolean cancellation = new AtomicBoolean(false);
		long runStartedNanos = System.nanoTime();
		String metricStatus = "failed";
		try {
			String controlledPlan = StateUtil.getStringValue(state, DAG_PLAN_INPUT, "");
			String planJson = controlledPlan.isBlank()
					? StateUtil.getStringValue(state, PLANNER_NODE_OUTPUT) : controlledPlan;
			var tasks = DagPlanAdapter.parse(planJson);
			String agentId = StateUtil.getStringValue(state, AGENT_ID);
			AgentDatasource active = agentDatasourceService.getCurrentAgentDatasource(Long.parseLong(agentId));
			if (active == null || active.getDatasourceId() == null || active.getDatasource() == null || active.getSelectTables() == null
					|| active.getSelectTables().isEmpty()) {
				throw new IllegalStateException("DAG execution requires an active authorized datasource");
			}
			DbConfigBO config = datasourceService.getDbConfig(active.getDatasource());
			if (config == null) {
				throw new IllegalStateException("DAG datasource configuration is missing");
			}
			if (deduplicateQueries) {
				var merged = DagQueryDeduplicator.deduplicate(tasks, agentId,
						active.getDatasourceId().toString(), new HashSet<>(active.getSelectTables()));
				tasks = merged.tasks();
				mergedCount = merged.merged();
				if (dagObservability != null) dagObservability.merged(mergedCount);
			}
			Accessor accessor = accessorFactory.getAccessorByDbConfig(config);
			var columnScope = columnPolicyService == null
					? com.alibaba.cloud.ai.dataagent.service.sql.ColumnAccessScope.disabled()
					: columnPolicyService.scope(active);
			DagRunStore.Lease lease = null;
			DagRunStore.Scope scope = null;
			String runId = StateUtil.getStringValue(state, TRACE_THREAD_ID, "");
			if (persistenceEnabled) {
				if (dagRunStore == null) throw new IllegalStateException("DAG persistence store unavailable");
				if (runId.isBlank()) throw new IllegalStateException("DAG run identity missing");
				scope = new DagRunStore.Scope("agent:" + agentId, agentId, active.getDatasourceId().toString(),
							columnScope.authorizationTokens(new HashSet<>(active.getSelectTables())), null);
				lease = dagRunStore.begin(runId, scope, tasks,
						Duration.ofHours(24), Duration.ofMillis(requestTimeoutMillis + 30_000));
			}
			if (!runId.isBlank() && cancellationRegistry != null) {
				cancellation = cancellationRegistry.register(runId, persistenceEnabled ? dagRunStore : null, scope);
				registeredRunId = runId;
			}
			DagRunStore.Lease currentLease = lease;
			long executionVersion = currentLease == null ? 1 : currentLease.epoch();
			eventVersion = executionVersion;
			var startedAt = new ConcurrentHashMap<String, Instant>();
			var repairCounts = new ConcurrentHashMap<String, AtomicInteger>();
			if (dagEventStream != null) dagEventStream.emitPlan(eventRunId, executionVersion, tasks);
			if (dagEventStream != null && currentLease != null) for (DagTask task : tasks) {
				if (currentLease.reusableOutputs().containsKey(task.outputKey())) {
					dagEventStream.emit(eventRunId, executionVersion, "NODE_SUCCEEDED", task,
							"SUCCEEDED", null, null, 0, null, "已复用有效结果");
				}
			}
			if (dagObservability != null && currentLease != null)
				dagObservability.reused(currentLease.reusableOutputs().size());
			var readyNanos = new ConcurrentHashMap<String, Long>();
			var startedNanos = new ConcurrentHashMap<String, Long>();
			SchemaDTO authorizedSchema = sqlLocalRepairEnabled && nl2SqlService != null
					? columnScope.filteredCopy(StateUtil.getObjectValue(state, TABLE_RELATION_OUTPUT, SchemaDTO.class)) : null;
			String originalQuestion = authorizedSchema != null ? StateUtil.getCanonicalQuery(state) : "";
			String evidence = authorizedSchema != null && !columnScope.enabled()
					? StateUtil.getStringValue(state, EVIDENCE, "") : "";
			DagBusinessTasks.SqlRepairer repairer = sqlLocalRepairEnabled
					? DagSqlRepairFactory.create(nl2SqlService, authorizedSchema, originalQuestion, evidence,
							config.getDialectType(), requestTimeoutMillis) : null;
			java.util.function.BiConsumer<DagTask, SqlFailureClassifier.Failure> repairing = (task, failure) -> {
				int count = repairCounts.computeIfAbsent(task.id(), ignored -> new AtomicInteger()).incrementAndGet();
				if (dagObservability != null) dagObservability.repair();
				if (dagEventStream != null) dagEventStream.emit(eventRunId, executionVersion,
						"NODE_REPAIRING", task, "REPAIRING", startedAt.get(task.id()), null,
						count, failure.category().name(), null);
			};
			var authorizationTokens = columnScope.authorizationTokens(new HashSet<>(active.getSelectTables()));
			java.util.function.BooleanSupplier authorizationStillValid = () -> {
				var fresh = agentDatasourceService.getCurrentAgentDatasource(Long.valueOf(agentId));
				if (fresh == null || !active.getDatasourceId().equals(fresh.getDatasourceId())
						|| fresh.getSelectTables() == null) return false;
				var freshColumns = columnPolicyService == null
						? com.alibaba.cloud.ai.dataagent.service.sql.ColumnAccessScope.disabled()
						: columnPolicyService.scope(fresh);
				return authorizationTokens.equals(freshColumns.authorizationTokens(new HashSet<>(fresh.getSelectTables())));
			};
			DagExecutor.TaskHandler taskHandler = currentLease == null
					? DagBusinessTasks.handler(config, accessor, new HashSet<>(active.getSelectTables()), sqlSafetyPolicy,
							columnScope, repairer, cancellation, new AtomicInteger(), maxSqlRepairModelCalls,
							authorizationStillValid, repairing)
					: DagBusinessTasks.handler(config, accessor, new HashSet<>(active.getSelectTables()), sqlSafetyPolicy,
							columnScope, repairer, cancellation,
							() -> dagRunStore.tryAcquireModelCall(currentLease, maxSqlRepairModelCalls),
							authorizationStillValid, repairing);
			DagExecutor.TaskListener persisted = currentLease == null ? null : dagRunStore.listener(currentLease);
			DagExecutor.TaskListener events = new DagExecutor.TaskListener() {
				public void ready(DagTask task) {
					readyNanos.put(task.id(), System.nanoTime());
					if (dagEventStream != null) dagEventStream.emit(eventRunId, executionVersion,
							"NODE_READY", task, "READY", null, null, 0, null, null);
				}
				public void started(DagTask task) {
					if (persisted != null) persisted.started(task);
					Instant now = Instant.now();
					startedAt.put(task.id(), now);
					startedNanos.put(task.id(), System.nanoTime());
					if (dagEventStream != null) dagEventStream.emit(eventRunId, executionVersion,
							"NODE_RUNNING", task, "RUNNING", now, null, 0, null, null);
				}
				public void succeeded(DagTask task, String value) {
					if (persisted != null) persisted.succeeded(task, value);
					if (dagObservability != null) dagObservability.nodeFinished(task.type(), "succeeded",
						System.nanoTime() - startedNanos.getOrDefault(task.id(), System.nanoTime()),
						startedNanos.getOrDefault(task.id(), System.nanoTime()) - readyNanos.getOrDefault(task.id(), System.nanoTime()));
					if (dagEventStream != null) dagEventStream.emit(eventRunId, executionVersion,
							"NODE_SUCCEEDED", task, "SUCCEEDED", startedAt.get(task.id()), Instant.now(),
							repairCounts.getOrDefault(task.id(), new AtomicInteger()).get(), null, "已生成结果");
				}
				public void failed(DagTask task, Exception error) {
					if (persisted != null) persisted.failed(task, error);
					if (dagObservability != null) dagObservability.nodeFinished(task.type(), "failed",
						System.nanoTime() - startedNanos.getOrDefault(task.id(), System.nanoTime()),
						startedNanos.getOrDefault(task.id(), System.nanoTime()) - readyNanos.getOrDefault(task.id(), System.nanoTime()));
					if (dagEventStream != null) dagEventStream.emit(eventRunId, executionVersion,
							"NODE_FAILED", task, "FAILED", startedAt.get(task.id()), Instant.now(),
							repairCounts.getOrDefault(task.id(), new AtomicInteger()).get(),
							SqlFailureClassifier.classify(error).category().name(), "任务失败");
				}
				public void skipped(DagTask task) {
					if (dagEventStream != null) dagEventStream.emit(eventRunId, executionVersion,
							"NODE_SKIPPED", task, "SKIPPED", null, Instant.now(), 0, null, "上游任务失败");
				}
			};
			var run = executor.execute(tasks, DagPlanAdapter.ALLOWED_TYPES,
					dagObservability == null ? taskHandler : dagObservability.trace(eventRunId, executionVersion, taskHandler),
					maxParallelPerRequest, requestTimeoutMillis, maxResultCharacters, cancellation,
					currentLease == null ? Map.of() : currentLease.reusableOutputs(),
					events);
			message = JsonUtil.getObjectMapper().writeValueAsString(run);
			success = run.status().values().stream().allMatch(status -> status == DagExecutor.Status.SUCCEEDED);
			boolean interrupted = cancellation.get() || run.status().containsValue(DagExecutor.Status.CANCELLED);
			if (currentLease != null && !cancellation.get()) dagRunStore.finish(currentLease, success);
			metricStatus = interrupted ? "interrupted" : success ? "succeeded" : "failed";
			if (dagEventStream != null) for (DagTask task : tasks) {
				if (run.status().get(task.id()) == DagExecutor.Status.CANCELLED) {
					dagEventStream.emit(eventRunId, executionVersion, "NODE_CANCELLED", task,
							"CANCELLED", startedAt.get(task.id()), Instant.now(),
							repairCounts.getOrDefault(task.id(), new AtomicInteger()).get(), null, null);
				}
			}
			if (dagEventStream != null) dagEventStream.emit(eventRunId, executionVersion,
					interrupted ? "RUN_INTERRUPTED" : success ? "RUN_COMPLETED" : "RUN_FAILED",
					null, interrupted ? "CANCELLED" : success ? "SUCCEEDED" : "FAILED",
					null, Instant.now(), null, null, null);
		}
		catch (Exception error) {
			if (cancellation.get() || error instanceof InterruptedException) metricStatus = "interrupted";
			message = "DAG 执行终止：" + error.getMessage();
			if (dagEventStream != null) dagEventStream.emit(eventRunId, eventVersion, "RUN_FAILED",
					null, "FAILED", null, Instant.now(), null, "UNKNOWN", "执行终止");
		}
		finally {
			if (dagObservability != null) dagObservability.runFinished(metricStatus, System.nanoTime() - runStartedNanos);
			if (registeredRunId != null) cancellationRegistry.unregister(registeredRunId, cancellation);
		}
		String finalMessage = message;
		boolean finalSuccess = success;
		int finalMergedCount = mergedCount;
		Flux<ChatResponse> display = Flux.just(ChatResponseUtil.createResponse(finalMessage));
		Flux<GraphResponse<StreamingOutput>> generator = FluxUtil.createStreamingGeneratorWithMessages(this.getClass(),
				state, ignored -> Map.of(FINAL_ANSWER, finalMessage, DAG_RESULT, finalMessage,
						DAG_SUCCESS, finalSuccess, DAG_MERGED_COUNT, finalMergedCount), display);
		return Map.of(DAG_EXECUTION_NODE, generator);
	}
}
