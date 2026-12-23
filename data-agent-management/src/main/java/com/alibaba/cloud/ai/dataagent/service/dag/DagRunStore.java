package com.alibaba.cloud.ai.dataagent.service.dag;

import com.alibaba.cloud.ai.dataagent.util.JsonUtil;
import com.alibaba.cloud.ai.dataagent.service.sql.SqlFailureClassifier;
import com.fasterxml.jackson.core.type.TypeReference;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.HexFormat;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Durable, request-scoped DAG journal. No transaction spans task execution. */
@Component
public final class DagRunStore {

	public record Scope(String ownerKey, String agentId, String datasourceId, Set<String> authorizedTables,
			String dataVersion) { }

	public record Lease(String runId, int epoch, List<DagTask> tasks, Map<String, String> reusableOutputs,
			int reused, Map<String, Long> resumePhaseNanos) { }

	private final JdbcTemplate jdbc;
	private final TransactionTemplate transactions;

	@Value("${spring.ai.alibaba.data-agent.dag.persistence-enabled:false}")
	private boolean persistenceEnabled;

	public DagRunStore(JdbcTemplate jdbc, PlatformTransactionManager manager) {
		this.jdbc = jdbc;
		this.transactions = new TransactionTemplate(manager);
	}

	public Lease begin(String runId, Scope scope, List<DagTask> tasks, Duration retention,
			Duration leaseDuration) {
		purgeExpired(50);
		DagPlanValidator.validate(tasks, DagPlanAdapter.ALLOWED_TYPES, 32, 12);
		if (runId == null || runId.isBlank() || scope.ownerKey() == null || scope.ownerKey().isBlank()
				|| scope.authorizedTables() == null || scope.authorizedTables().isEmpty()
				|| retention.isNegative() || leaseDuration.isNegative()) {
			throw new IllegalArgumentException("Invalid durable DAG scope or retention");
		}
		String json;
		try {
			json = JsonUtil.getObjectMapper().writeValueAsString(tasks);
		}
		catch (Exception error) {
			throw new IllegalArgumentException("Unable to serialize DAG plan", error);
		}
		try {
			transactions.execute(ignored -> {
			jdbc.update("INSERT INTO dag_run(run_id,owner_key,agent_id,datasource_id,authorization_hash,plan_hash,"
					+ "plan_version,plan_json,data_version,status,expires_at) VALUES(?,?,?,?,?,?,1,?,?,'CREATED',?)",
					runId, scope.ownerKey(), scope.agentId(), scope.datasourceId(),
					hash(scope.authorizedTables().stream().sorted().toList().toString()), hash(json), json,
					scope.dataVersion(), Timestamp.from(Instant.now().plus(retention)));
			for (DagTask task : tasks) {
				jdbc.update("INSERT INTO dag_task_run(run_id,task_id,output_key,status) VALUES(?,?,?,'PENDING')",
						runId, task.id(), task.outputKey());
			}
			return null;
			});
		}
		catch (DuplicateKeyException existing) {
			// A repeated request must pass scope, plan and lease checks below.
		}
		return acquire(runId, scope, tasks, leaseDuration);
	}

	public Lease resume(String runId, Scope scope, Duration leaseDuration) {
		return acquire(runId, scope, null, leaseDuration);
	}

	/** Reserve budget before an external model call. The claim survives process crashes. */
	public boolean tryAcquireModelCall(Lease lease, int limit) {
		if (limit < 1) return false;
		return jdbc.update("UPDATE dag_run SET model_calls=model_calls+1 WHERE run_id=? AND epoch=? "
				+ "AND status='RUNNING' AND model_calls<?", lease.runId(), lease.epoch(), limit) == 1;
	}

	private Lease acquire(String runId, Scope scope, List<DagTask> supplied, Duration leaseDuration) {
		return transactions.execute(ignored -> {
			long started = System.nanoTime();
			var rows = jdbc.queryForList("SELECT owner_key,agent_id,datasource_id,authorization_hash,plan_hash,plan_version,"
					+ "plan_json,data_version,status,expires_at FROM dag_run WHERE run_id=?", runId);
			long runRead = System.nanoTime();
			if (rows.size() != 1) {
				throw new IllegalArgumentException("Unknown DAG run");
			}
			Map<String, Object> row = rows.get(0);
			String json = (String) row.get("plan_json");
			if (((Number) row.get("plan_version")).intValue() != 1) {
				throw new IllegalStateException("Unsupported DAG plan version");
			}
			if (!scope.ownerKey().equals(row.get("owner_key")) || !scope.agentId().equals(row.get("agent_id"))
					|| !scope.datasourceId().equals(row.get("datasource_id"))
					|| !hash(scope.authorizedTables().stream().sorted().toList().toString())
						.equals(row.get("authorization_hash"))
					|| supplied != null && !hash(serialize(supplied)).equals(row.get("plan_hash"))) {
				throw new SecurityException("DAG run ownership, authorization or plan changed");
			}
			if (((Timestamp) row.get("expires_at")).toInstant().isBefore(Instant.now())) {
				throw new IllegalStateException("DAG run expired");
			}
			if ("CANCELLED".equals(row.get("status")) || "SUCCEEDED".equals(row.get("status"))) {
				throw new IllegalStateException("DAG run is terminal");
			}
			long scopeChecked = System.nanoTime();
			List<DagTask> tasks = deserialize(json);
			DagPlanValidator.validate(tasks, DagPlanAdapter.ALLOWED_TYPES, 32, 12);
			long decoded = System.nanoTime();
			var completed = jdbc.queryForList("SELECT task_id,output_key,status,output_json,error_category,attempts,retry_after "
					+ "FROM dag_task_run WHERE run_id=?", runId);
			long nodesRead = System.nanoTime();
			if (completed.size() != tasks.size()) {
				throw new IllegalStateException("Incomplete DAG journal");
			}
			for (var taskRow : completed) {
				if ("FAILED".equals(taskRow.get("status"))
						&& (!"TRANSIENT".equals(taskRow.get("error_category"))
							|| ((Number) taskRow.get("attempts")).intValue() >= 3)) {
					throw new IllegalStateException("DAG task is not retryable: " + taskRow.get("task_id"));
				}
				if ("FAILED".equals(taskRow.get("status")) && taskRow.get("retry_after") != null
						&& ((Timestamp) taskRow.get("retry_after")).toInstant().isAfter(Instant.now())) {
					throw new IllegalStateException("DAG retry backoff has not elapsed");
				}
			}
			int claimed = jdbc.update("UPDATE dag_run SET status='RUNNING',epoch=epoch+1,lease_until=?,"
					+ "updated_at=CURRENT_TIMESTAMP WHERE run_id=? AND (status IN ('CREATED','FAILED','INTERRUPTED') "
					+ "OR (status='RUNNING' AND lease_until<CURRENT_TIMESTAMP))",
					Timestamp.from(Instant.now().plus(leaseDuration)), runId);
			if (claimed != 1) {
				throw new IllegalStateException("DAG run already has an active executor");
			}
			int epoch = jdbc.queryForObject("SELECT epoch FROM dag_run WHERE run_id=?", Integer.class, runId);
			boolean stableData = scope.dataVersion() != null && scope.dataVersion().equals(row.get("data_version"));
			Map<String, String> reusable = new HashMap<>();
			if (stableData) {
				for (var taskRow : completed) {
					if ("SUCCEEDED".equals(taskRow.get("status")) && taskRow.get("output_json") != null) {
						reusable.put((String) taskRow.get("output_key"), (String) taskRow.get("output_json"));
					}
				}
			}
			// Without a trusted data version, SQL results and all descendants are rerun.
			if (!stableData) {
				jdbc.update("UPDATE dag_task_run SET status='PENDING',output_json=NULL WHERE run_id=?", runId);
				jdbc.update("UPDATE dag_run SET data_version=? WHERE run_id=? AND epoch=?",
						scope.dataVersion(), runId, epoch);
			}
			long acquired = System.nanoTime();
			return new Lease(runId, epoch, tasks, Map.copyOf(reusable), reusable.size(), Map.of(
					"run_read", runRead - started, "scope_check", scopeChecked - runRead,
					"plan_decode", decoded - scopeChecked, "nodes_read", nodesRead - decoded,
					"claim_and_reuse", acquired - nodesRead));
		});
	}

	public DagExecutor.TaskListener listener(Lease lease) {
		return new DagExecutor.TaskListener() {
			@Override public void started(DagTask task) {
				int count = jdbc.update("UPDATE dag_task_run SET status='RUNNING',epoch=?,attempts=attempts+1,"
						+ "started_at=CURRENT_TIMESTAMP,retry_after=NULL WHERE run_id=? AND task_id=? AND status<>'SUCCEEDED' "
						+ "AND EXISTS(SELECT 1 FROM dag_run WHERE run_id=? AND epoch=? AND status='RUNNING')",
						lease.epoch(), lease.runId(), task.id(), lease.runId(), lease.epoch());
				if (count != 1) throw new IllegalStateException("DAG task claim lost: " + task.id());
			}
			@Override public void succeeded(DagTask task, String value) {
				int count = jdbc.update("UPDATE dag_task_run SET status='SUCCEEDED',output_json=?,error_category=NULL,"
						+ "error_message=NULL,finished_at=CURRENT_TIMESTAMP WHERE run_id=? AND task_id=? "
						+ "AND epoch=? AND status='RUNNING' AND EXISTS(SELECT 1 FROM dag_run WHERE run_id=? "
						+ "AND epoch=? AND status='RUNNING')", value, lease.runId(), task.id(), lease.epoch(),
						lease.runId(), lease.epoch());
				if (count != 1) throw new IllegalStateException("DAG task result commit lost: " + task.id());
			}
			@Override public void failed(DagTask task, Exception error) {
				var failure = SqlFailureClassifier.classify(error);
				String category = failure.transientFailure() ? "TRANSIENT" : "PERMANENT";
				String message = failure.category() == SqlFailureClassifier.Category.UNKNOWN
						? "无法分类的任务错误" : failure.safeFeedback();
				int attempts = jdbc.queryForObject("SELECT attempts FROM dag_task_run WHERE run_id=? AND task_id=?",
						Integer.class, lease.runId(), task.id());
				Timestamp retryAfter = "TRANSIENT".equals(category)
						? Timestamp.from(Instant.now().plusMillis(250L << Math.min(attempts - 1, 4))) : null;
				jdbc.update("UPDATE dag_task_run SET status='FAILED',error_category=?,error_message=?,"
						+ "retry_after=?,finished_at=CURRENT_TIMESTAMP WHERE run_id=? AND task_id=? AND epoch=? AND status='RUNNING'",
						category, message.substring(0, Math.min(1000, message.length())), retryAfter,
						lease.runId(), task.id(), lease.epoch());
			}
		};
	}

	public void finish(Lease lease, boolean success) {
		int count = jdbc.update("UPDATE dag_run SET status=?,lease_until=NULL,updated_at=CURRENT_TIMESTAMP "
				+ "WHERE run_id=? AND epoch=? AND status='RUNNING'", success ? "SUCCEEDED" : "FAILED",
				lease.runId(), lease.epoch());
		if (count != 1) throw new IllegalStateException("DAG run completion lost");
	}

	public boolean cancel(String runId, Scope scope) {
		return jdbc.update("UPDATE dag_run SET status='CANCELLED',epoch=epoch+1,lease_until=NULL "
				+ "WHERE run_id=? AND owner_key=? AND agent_id=? AND datasource_id=? AND authorization_hash=? "
				+ "AND status IN ('CREATED','RUNNING','FAILED','INTERRUPTED')", runId, scope.ownerKey(), scope.agentId(),
				scope.datasourceId(), hash(scope.authorizedTables().stream().sorted().toList().toString())) == 1;
	}

	public boolean interrupt(String runId, Scope scope) {
		return jdbc.update("UPDATE dag_run SET status='INTERRUPTED',epoch=epoch+1,lease_until=NULL "
				+ "WHERE run_id=? AND owner_key=? AND agent_id=? AND datasource_id=? AND authorization_hash=? "
				+ "AND status='RUNNING'", runId, scope.ownerKey(), scope.agentId(), scope.datasourceId(),
				hash(scope.authorizedTables().stream().sorted().toList().toString())) == 1;
	}

	public Map<String, Object> status(String runId, Scope scope) {
		var rows = jdbc.queryForList("SELECT run_id,status,epoch,created_at,updated_at FROM dag_run "
				+ "WHERE run_id=? AND owner_key=? AND agent_id=? AND datasource_id=? AND authorization_hash=?",
				runId, scope.ownerKey(), scope.agentId(), scope.datasourceId(),
				hash(scope.authorizedTables().stream().sorted().toList().toString()));
		if (rows.size() != 1) throw new SecurityException("Unknown or unauthorized DAG run");
		var response = new HashMap<String, Object>(rows.get(0));
		var nodes = jdbc.queryForList("SELECT task_id,status,attempts,started_at,finished_at,error_category "
				+ "FROM dag_task_run WHERE run_id=? ORDER BY task_id", runId);
		response.put("nodes", nodes.stream().map(node -> {
			var safe = new HashMap<String, Object>();
			for (String field : List.of("task_id", "status", "attempts", "error_category")) {
				if (node.get(field) != null) safe.put(field, node.get(field));
			}
			if (node.get("started_at") instanceof Timestamp start
					&& node.get("finished_at") instanceof Timestamp finish) {
				safe.put("duration_ms", Math.max(0, finish.getTime() - start.getTime()));
			}
			return Map.copyOf(safe);
		}).toList());
		return Map.copyOf(response);
	}

	public int purgeExpired(int limit) {
		if (limit < 1 || limit > 500) throw new IllegalArgumentException("Invalid DAG purge limit");
		return transactions.execute(ignored -> {
			List<String> ids = jdbc.queryForList("SELECT run_id FROM dag_run WHERE expires_at<CURRENT_TIMESTAMP "
					+ "ORDER BY expires_at LIMIT ?", String.class, limit);
			for (String id : ids) {
				jdbc.update("DELETE FROM dag_task_run WHERE run_id=?", id);
				jdbc.update("DELETE FROM dag_run WHERE run_id=? AND expires_at<CURRENT_TIMESTAMP", id);
			}
			return ids.size();
		});
	}

	@Scheduled(initialDelayString = "${spring.ai.alibaba.data-agent.dag.purge-initial-delay-ms:3600000}",
			fixedDelayString = "${spring.ai.alibaba.data-agent.dag.purge-delay-ms:3600000}")
	public void scheduledPurge() {
		if (persistenceEnabled) purgeExpired(500);
	}

	private static String serialize(List<DagTask> tasks) {
		try { return JsonUtil.getObjectMapper().writeValueAsString(tasks); }
		catch (Exception error) { throw new IllegalArgumentException("Invalid DAG plan", error); }
	}

	private static List<DagTask> deserialize(String json) {
		try { return JsonUtil.getObjectMapper().readValue(json, new TypeReference<List<DagTask>>() { }); }
		catch (Exception error) { throw new IllegalStateException("Invalid persisted DAG plan", error); }
	}

	private static String hash(String value) {
		try {
			return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
					.digest(value.getBytes(StandardCharsets.UTF_8)));
		}
		catch (Exception error) { throw new IllegalStateException(error); }
	}
}
