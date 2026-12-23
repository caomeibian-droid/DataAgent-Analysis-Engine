package com.alibaba.cloud.ai.dataagent.service.dag;

import com.alibaba.cloud.ai.dataagent.bo.DbConfigBO;
import com.alibaba.cloud.ai.dataagent.bo.schema.ResultSetBO;
import com.alibaba.cloud.ai.dataagent.connector.DbQueryParameter;
import com.alibaba.cloud.ai.dataagent.connector.accessor.Accessor;
import com.alibaba.cloud.ai.dataagent.service.sql.SqlSafetyPolicy;
import com.alibaba.cloud.ai.dataagent.service.sql.SqlFailureClassifier;
import com.alibaba.cloud.ai.dataagent.service.sql.ColumnAccessScope;
import com.alibaba.cloud.ai.dataagent.service.sql.SqlRepairFingerprint;
import com.alibaba.cloud.ai.dataagent.util.JsonUtil;
import com.alibaba.cloud.ai.dataagent.util.SqlUtil;
import com.alibaba.druid.sql.ast.statement.SQLSelectQueryBlock;
import com.alibaba.druid.sql.ast.statement.SQLSelectStatement;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

/** Shared task implementation for first execution and durable resume. */
public final class DagBusinessTasks {
	@FunctionalInterface
	public interface SqlRepairer {
		String repair(DagTask task, String failedSql, String safeError) throws Exception;
	}

	private DagBusinessTasks() { }

	public static DagExecutor.TaskHandler handler(DbConfigBO config, Accessor accessor,
			Set<String> authorizedTables, SqlSafetyPolicy safety) {
		return handler(config, accessor, authorizedTables, safety, ColumnAccessScope.disabled(), null,
				new AtomicBoolean(), new AtomicInteger(), 0);
	}

	public static DagExecutor.TaskHandler handler(DbConfigBO config, Accessor accessor,
			Set<String> authorizedTables, SqlSafetyPolicy safety, SqlRepairer repairer,
			AtomicBoolean cancelled, AtomicInteger modelCalls, int maxModelCalls) {
		return handler(config, accessor, authorizedTables, safety, ColumnAccessScope.disabled(), repairer,
				cancelled, modelCalls, maxModelCalls);
	}

	public static DagExecutor.TaskHandler handler(DbConfigBO config, Accessor accessor,
			Set<String> authorizedTables, SqlSafetyPolicy safety, ColumnAccessScope columns, SqlRepairer repairer,
			AtomicBoolean cancelled, AtomicInteger modelCalls, int maxModelCalls) {
		return handler(config, accessor, authorizedTables, safety, columns, repairer, cancelled,
				() -> acquireBudget(modelCalls, maxModelCalls));
	}

	public static DagExecutor.TaskHandler handler(DbConfigBO config, Accessor accessor,
			Set<String> authorizedTables, SqlSafetyPolicy safety, ColumnAccessScope columns, SqlRepairer repairer,
			AtomicBoolean cancelled, AtomicInteger modelCalls, int maxModelCalls,
			BooleanSupplier authorizationStillValid) {
		return handler(config, accessor, authorizedTables, safety, columns, repairer, cancelled,
				() -> acquireBudget(modelCalls, maxModelCalls), authorizationStillValid);
	}

	public static DagExecutor.TaskHandler handler(DbConfigBO config, Accessor accessor,
			Set<String> authorizedTables, SqlSafetyPolicy safety, ColumnAccessScope columns, SqlRepairer repairer,
			AtomicBoolean cancelled, AtomicInteger modelCalls, int maxModelCalls,
			BooleanSupplier authorizationStillValid,
			java.util.function.BiConsumer<DagTask, SqlFailureClassifier.Failure> repairing) {
		return handler(config, accessor, authorizedTables, safety, columns, repairer, cancelled,
				() -> acquireBudget(modelCalls, maxModelCalls), authorizationStillValid, repairing);
	}

	public static DagExecutor.TaskHandler handler(DbConfigBO config, Accessor accessor,
			Set<String> authorizedTables, SqlSafetyPolicy safety, ColumnAccessScope columns, SqlRepairer repairer,
			AtomicBoolean cancelled, BooleanSupplier modelCallPermit) {
		return handler(config, accessor, authorizedTables, safety, columns, repairer, cancelled,
				modelCallPermit, () -> true);
	}

	public static DagExecutor.TaskHandler handler(DbConfigBO config, Accessor accessor,
			Set<String> authorizedTables, SqlSafetyPolicy safety, ColumnAccessScope columns, SqlRepairer repairer,
			AtomicBoolean cancelled, BooleanSupplier modelCallPermit, BooleanSupplier authorizationStillValid) {
		return handler(config, accessor, authorizedTables, safety, columns, repairer, cancelled,
				modelCallPermit, authorizationStillValid, (task, failure) -> { });
	}

	public static DagExecutor.TaskHandler handler(DbConfigBO config, Accessor accessor,
			Set<String> authorizedTables, SqlSafetyPolicy safety, ColumnAccessScope columns, SqlRepairer repairer,
			AtomicBoolean cancelled, BooleanSupplier modelCallPermit, BooleanSupplier authorizationStillValid,
			java.util.function.BiConsumer<DagTask, SqlFailureClassifier.Failure> repairing) {
		return (task, inputs) -> {
			if (DagPlanAdapter.COMBINE.equals(task.type())) {
				return JsonUtil.getObjectMapper().writeValueAsString(inputs);
			}
			if (DagPlanAdapter.YOY.equals(task.type()) || DagPlanAdapter.RANK.equals(task.type())
					|| DagPlanAdapter.SHARE.equals(task.type())) {
				return DagMetricCalculator.calculate(task.type(), inputs);
			}
			String sql = task.parameters().get("value");
			int repairs = 0;
			DbQueryParameter parameter = new DbQueryParameter();
			parameter.setSchema(config.getSchema());
			ResultSetBO result;
			for (int attempt = 1; ; attempt++) {
				if (cancelled.get() || Thread.currentThread().isInterrupted()) {
					throw new java.util.concurrent.CancellationException("DAG SQL task cancelled");
				}
				if (!authorizationStillValid.getAsBoolean()) throw new SecurityException("DAG authorization changed");
				var rejection = safety.validate(SqlUtil.parseGeneratedSql(sql, config.getDialectType()),
						config.getSchema(), authorizedTables, config.getUrl(), columns);
				if (rejection.isPresent()) throw new IllegalArgumentException("SQL safety rejection: " + rejection.get());
				parameter.setSql(sql);
				try {
					result = accessor.executeSqlAndReturnObject(config, parameter);
					break;
				}
				catch (Exception error) {
					var failure = SqlFailureClassifier.classify(error);
					if (failure.transientFailure() && attempt < 2) {
						Thread.sleep(100L * attempt);
						continue;
					}
					if (failure.repairable() && repairs == 0 && repairer != null &&
							modelCallPermit.getAsBoolean() && !cancelled.get()) {
						repairing.accept(task, failure);
						String repaired = repairer.repair(task, sql, failure.safeFeedback());
						if (cancelled.get() || Thread.currentThread().isInterrupted()) {
							throw new java.util.concurrent.CancellationException("DAG SQL repair cancelled");
						}
						if (repaired == null || repaired.isBlank() || sameSql(sql, repaired, config)) {
							throw new IllegalStateException("DAG SQL repair produced repeated or empty SQL", error);
						}
						if (!sameProjection(sql, repaired, config)) {
							throw new IllegalStateException("DAG SQL repair changed the downstream output contract", error);
						}
						// The next loop iteration applies the same final AST policy before JDBC.
						sql = repaired;
						repairs++;
						continue;
					}
					throw new IllegalStateException(failure.safeFeedback(), error);
				}
			}
			if (result.getErrorMsg() != null && !result.getErrorMsg().isBlank()) {
				throw new IllegalStateException("数据库返回无法分类的错误结果");
			}
			if (cancelled.get() || Thread.currentThread().isInterrupted()) {
				throw new java.util.concurrent.CancellationException("DAG SQL task cancelled");
			}
			if (!authorizationStillValid.getAsBoolean()) throw new SecurityException("DAG authorization changed");
			if (repairs > 0 && task.parameters().containsKey("result_semantics")) {
				validateRepairedResult(result);
			}
			return JsonUtil.getObjectMapper().writeValueAsString(result);
		};
	}

	private static boolean acquireBudget(AtomicInteger used, int limit) {
		while (true) {
			int current = used.get();
			if (current >= limit) return false;
			if (used.compareAndSet(current, current + 1)) return true;
		}
	}

	private static boolean sameSql(String first, String second, DbConfigBO config) {
		var before = SqlRepairFingerprint.of(first, config.getDialectType(), config.getUrl(), "dag");
		var after = SqlRepairFingerprint.of(second, config.getDialectType(), config.getUrl(), "dag");
		return first.strip().equalsIgnoreCase(second.strip()) || before.isPresent() && before.equals(after);
	}

	private static boolean sameProjection(String first, String second, DbConfigBO config) {
		List<String> before = projection(first, config);
		return !before.isEmpty() && before.equals(projection(second, config));
	}

	private static List<String> projection(String sql, DbConfigBO config) {
		var parsed = SqlUtil.parseGeneratedSql(sql, config.getDialectType());
		if (parsed.error().isPresent() || !(parsed.statement() instanceof SQLSelectStatement select)
				|| !(select.getSelect().getQuery() instanceof SQLSelectQueryBlock block)) return List.of();
		var items = block.getSelectList();
		if (items.isEmpty() || items.stream().anyMatch(item -> item.getAlias() == null || item.getAlias().isBlank())) {
			return List.of();
		}
		return items.stream().map(item -> item.getAlias().replace("`", "").replace("\"", "")
				.toLowerCase(Locale.ROOT)).toList();
	}

	private static void validateRepairedResult(ResultSetBO result) {
		if (result.getColumn() == null || result.getColumn().size() != 2
				|| !result.getColumn().stream().map(name -> name.toLowerCase(Locale.ROOT))
						.toList().equals(List.of("region", "sales")) || result.getData() == null) {
			throw new IllegalStateException("Repaired SQL result does not match the region/sales contract");
		}
		for (var row : result.getData()) {
			String region = row.get("region");
			String sales = row.get("sales");
			if (region == null || region.isBlank() || !row.containsKey("sales")) {
				throw new IllegalStateException("Repaired SQL result has missing region or sales");
			}
			try { if (sales != null) new java.math.BigDecimal(sales); }
			catch (NumberFormatException invalid) {
				throw new IllegalStateException("Repaired SQL sales result is not numeric", invalid);
			}
		}
	}
}
