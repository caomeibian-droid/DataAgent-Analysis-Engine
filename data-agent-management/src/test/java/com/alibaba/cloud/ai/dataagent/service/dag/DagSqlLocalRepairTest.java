package com.alibaba.cloud.ai.dataagent.service.dag;

import com.alibaba.cloud.ai.dataagent.bo.DbConfigBO;
import com.alibaba.cloud.ai.dataagent.connector.DbQueryParameter;
import com.alibaba.cloud.ai.dataagent.connector.SqlExecutor;
import com.alibaba.cloud.ai.dataagent.connector.accessor.Accessor;
import com.alibaba.cloud.ai.dataagent.service.sql.SqlSafetyPolicy;
import java.sql.DriverManager;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class DagSqlLocalRepairTest {

	private static final String URL = "jdbc:h2:mem:dag_repair;MODE=MySQL;DATABASE_TO_LOWER=TRUE;DATABASE_TO_UPPER=FALSE;DB_CLOSE_DELAY=-1";

	private DbConfigBO config() throws Exception {
		try (var connection = DriverManager.getConnection(URL); var statement = connection.createStatement()) {
			statement.execute("CREATE SCHEMA IF NOT EXISTS product_db");
			statement.execute("DROP TABLE IF EXISTS product_db.orders");
			statement.execute("CREATE TABLE product_db.orders(amount DECIMAL(12,2))");
			statement.execute("INSERT INTO product_db.orders VALUES (12.50)");
		}
		return DbConfigBO.builder().url(URL).schema("product_db").dialectType("h2").build();
	}

	private Accessor accessor(DbConfigBO config) throws Exception {
		Accessor accessor = mock(Accessor.class);
		when(accessor.executeSqlAndReturnObject(any(), any(DbQueryParameter.class))).thenAnswer(call -> {
			DbQueryParameter parameter = call.getArgument(1);
			try (var connection = DriverManager.getConnection(URL)) {
				return SqlExecutor.executeSqlAndReturnObject(connection, config.getSchema(), parameter.getSql());
			}
		});
		return accessor;
	}

	private DagTask task(String sql) {
		return new DagTask("sales", DagPlanAdapter.SQL_QUERY, List.of(), Map.of(), "salesOut",
				Map.of("value", sql));
	}

	@Test
	void missingColumnIsRepairedLocallyAndExecutedAgainstH2() throws Exception {
		DbConfigBO config = config();
		Accessor accessor = accessor(config);
		AtomicInteger calls = new AtomicInteger();
		var handler = DagBusinessTasks.handler(config, accessor, Set.of("orders"), new SqlSafetyPolicy(),
				(t, sql, error) -> { calls.incrementAndGet(); return "SELECT amount AS sales FROM product_db.orders"; },
				new AtomicBoolean(), new AtomicInteger(), 12);
		String result = handler.run(task("SELECT missing AS sales FROM product_db.orders"), Map.of());
		assertThat(result).contains("12.50");
		assertThat(calls.get()).isEqualTo(1);
		verify(accessor, times(2)).executeSqlAndReturnObject(any(), any());
	}

	@Test
	void unauthorizedRepairIsRejectedBeforeSecondJdbcCall() throws Exception {
		DbConfigBO config = config();
		Accessor accessor = accessor(config);
		var handler = DagBusinessTasks.handler(config, accessor, Set.of("orders"), new SqlSafetyPolicy(),
				(t, sql, error) -> "SELECT amount AS sales FROM product_db.secret_table",
				new AtomicBoolean(), new AtomicInteger(), 12);
		assertThatThrownBy(() -> handler.run(task("SELECT missing AS sales FROM product_db.orders"), Map.of()))
				.hasMessageContaining("SQL safety rejection");
		verify(accessor, times(1)).executeSqlAndReturnObject(any(), any());
	}

	@Test
	void repeatedRepairAndExhaustedBudgetStop() throws Exception {
		DbConfigBO config = config();
		Accessor accessor = accessor(config);
		AtomicInteger modelCalls = new AtomicInteger();
		var repeated = DagBusinessTasks.handler(config, accessor, Set.of("orders"), new SqlSafetyPolicy(),
				(t, sql, error) -> "  select missing as sales from product_db.orders;",
				new AtomicBoolean(), modelCalls, 1);
		assertThatThrownBy(() -> repeated.run(task("SELECT missing AS sales FROM product_db.orders"), Map.of()))
				.hasMessageContaining("repeated");
		assertThat(modelCalls.get()).isEqualTo(1);
		var exhausted = DagBusinessTasks.handler(config, accessor, Set.of("orders"), new SqlSafetyPolicy(),
				(t, sql, error) -> { throw new AssertionError("model must not be called"); },
				new AtomicBoolean(), modelCalls, 1);
		assertThatThrownBy(() -> exhausted.run(task("SELECT missing FROM product_db.orders"), Map.of()))
				.hasMessageContaining("字段不存在");
	}

	@Test
	void changedOutputAliasIsRejectedWithoutSecondJdbcCall() throws Exception {
		DbConfigBO config = config();
		Accessor accessor = accessor(config);
		var handler = DagBusinessTasks.handler(config, accessor, Set.of("orders"), new SqlSafetyPolicy(),
				(t, sql, error) -> "SELECT amount AS different FROM product_db.orders",
				new AtomicBoolean(), new AtomicInteger(), 1);
		assertThatThrownBy(() -> handler.run(task("SELECT missing AS sales FROM product_db.orders"), Map.of()))
				.hasMessageContaining("output contract");
		verify(accessor, times(1)).executeSqlAndReturnObject(any(), any());
	}

	@Test
	void concurrentNodesShareOneModelCallBudget() throws Exception {
		DbConfigBO config = config();
		Accessor accessor = accessor(config);
		AtomicInteger modelCalls = new AtomicInteger();
		AtomicInteger repairInvocations = new AtomicInteger();
		var handler = DagBusinessTasks.handler(config, accessor, Set.of("orders"), new SqlSafetyPolicy(),
				(t, sql, error) -> {
					repairInvocations.incrementAndGet();
					return "SELECT amount AS sales FROM product_db.orders";
				}, new AtomicBoolean(), modelCalls, 1);
		var gate = new java.util.concurrent.CountDownLatch(1);
		var pool = java.util.concurrent.Executors.newFixedThreadPool(2);
		try {
			var first = pool.submit(() -> { gate.await(); return handler.run(task("SELECT missing AS sales FROM product_db.orders"), Map.of()); });
			var second = pool.submit(() -> { gate.await(); return handler.run(task("SELECT missing AS sales FROM product_db.orders"), Map.of()); });
			gate.countDown();
			int succeeded = 0;
			for (var future : List.of(first, second)) {
				try { future.get(); succeeded++; }
				catch (java.util.concurrent.ExecutionException expected) {
					assertThat(expected.getCause()).hasMessageContaining("字段不存在");
				}
			}
			assertThat(succeeded).isEqualTo(1);
			assertThat(modelCalls.get()).isEqualTo(1);
			assertThat(repairInvocations.get()).isEqualTo(1);
		}
		finally { pool.shutdownNow(); }
	}

	@Test
	void repairedBranchReleasesDownstreamWithoutRerunningIndependentBranch() throws Exception {
		DbConfigBO config = config();
		Accessor accessor = accessor(config);
		AtomicInteger repairs = new AtomicInteger();
		var handler = DagBusinessTasks.handler(config, accessor, Set.of("orders"), new SqlSafetyPolicy(),
				(t, sql, error) -> { repairs.incrementAndGet(); return "SELECT amount AS sales FROM product_db.orders"; },
				new AtomicBoolean(), new AtomicInteger(), 2);
		var bad = task("SELECT missing AS sales FROM product_db.orders");
		var good = new DagTask("independent", DagPlanAdapter.SQL_QUERY, List.of(), Map.of(), "otherOut",
				Map.of("value", "SELECT amount AS sales FROM product_db.orders"));
		var downstream = new DagTask("report", DagPlanAdapter.COMBINE, List.of("sales", "independent"),
				Map.of("repaired", "salesOut", "independent", "otherOut"), "reportOut",
				Map.of("value", "combine"));
		try (var executor = new DagExecutor()) {
			var result = executor.execute(List.of(bad, good, downstream), DagPlanAdapter.ALLOWED_TYPES,
					handler, 2, 10_000, 64_000, new AtomicBoolean());
			assertThat(result.status().values()).containsOnly(DagExecutor.Status.SUCCEEDED);
			assertThat(result.outputs().get("reportOut")).contains("repaired").contains("independent");
			assertThat(repairs.get()).isEqualTo(1);
			verify(accessor, times(3)).executeSqlAndReturnObject(any(), any());
		}
	}

	@Test
	void repairedResultWithChangedSalesTypeFailsBeforeDownstreamUse() throws Exception {
		DbConfigBO config = config();
		Accessor accessor = accessor(config);
		var handler = DagBusinessTasks.handler(config, accessor, Set.of("orders"), new SqlSafetyPolicy(),
				(t, sql, error) -> "SELECT '上海' AS region, 'wrong' AS sales FROM product_db.orders",
				new AtomicBoolean(), new AtomicInteger(), 1);
		var task = new DagTask("sales", DagPlanAdapter.SQL_QUERY, List.of(), Map.of(), "salesOut",
				Map.of("value", "SELECT '上海' AS region, missing AS sales FROM product_db.orders",
						"metric", "sales", "dimensions", "region", "filters", "none", "time_range", "2025",
						"result_semantics", "region sales"));
		assertThatThrownBy(() -> handler.run(task, Map.of())).hasMessageContaining("not numeric");
		verify(accessor, times(2)).executeSqlAndReturnObject(any(), any());
	}

	@Test
	void columnDeniedSqlNeverExecutesOrCallsRepairModel() throws Exception {
		DbConfigBO config = config();
		Accessor accessor = mock(Accessor.class);
		AtomicInteger modelCalls = new AtomicInteger();
		var columns = new com.alibaba.cloud.ai.dataagent.service.sql.ColumnAccessScope(true,
				Map.of("orders", Set.of("amount")));
		var handler = DagBusinessTasks.handler(config, accessor, Set.of("orders"), new SqlSafetyPolicy(), columns,
				(t, sql, error) -> { modelCalls.incrementAndGet(); return sql; },
				new AtomicBoolean(), new AtomicInteger(), 1);
		assertThatThrownBy(() -> handler.run(task("SELECT missing AS sales FROM product_db.orders"), Map.of()))
				.hasMessageContaining("Column access denied");
		verifyNoInteractions(accessor);
		assertThat(modelCalls).hasValue(0);
	}

	@Test
	void permissionChangeDuringRepairDropsLateSqlBeforeSecondJdbcCall() throws Exception {
		DbConfigBO config = config();
		Accessor accessor = accessor(config);
		AtomicBoolean authorized = new AtomicBoolean(true);
		var handler = DagBusinessTasks.handler(config, accessor, Set.of("orders"), new SqlSafetyPolicy(),
				com.alibaba.cloud.ai.dataagent.service.sql.ColumnAccessScope.disabled(),
				(t, sql, error) -> { authorized.set(false); return "SELECT amount AS sales FROM product_db.orders"; },
				new AtomicBoolean(), () -> true, authorized::get);
		assertThatThrownBy(() -> handler.run(task("SELECT missing AS sales FROM product_db.orders"), Map.of()))
				.isInstanceOf(SecurityException.class).hasMessageContaining("authorization changed");
		verify(accessor, times(1)).executeSqlAndReturnObject(any(), any());
	}
}
