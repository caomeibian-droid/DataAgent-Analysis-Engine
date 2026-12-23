package com.alibaba.cloud.ai.dataagent.service.dag;

import com.alibaba.cloud.ai.dataagent.connector.SqlExecutor;
import com.alibaba.cloud.ai.dataagent.service.sql.SqlSafetyPolicy;
import com.alibaba.cloud.ai.dataagent.util.JsonUtil;
import com.alibaba.cloud.ai.dataagent.util.SqlUtil;
import java.sql.DriverManager;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class DagBusinessComparisonTest {

	private static final String URL = "jdbc:h2:mem:dag_comparison;MODE=MySQL;DATABASE_TO_LOWER=TRUE;DATABASE_TO_UPPER=FALSE;DB_CLOSE_DELAY=-1";

	private static DagTask query(String id, int year) {
		String sql = "SELECT region, SUM(amount) AS sales FROM product_db.orders WHERE yr=" + year
				+ " GROUP BY region";
		return new DagTask(id, DagPlanAdapter.SQL_QUERY, List.of(), Map.of(), id + "Out", Map.of(
			"value", sql, "metric", "gross_sales", "dimensions", "region", "filters", "all_orders",
			"time_range", Integer.toString(year), "result_semantics", "sum_order_amount"));
	}

	private static DagTask metric(String id, String type, List<String> dependencies, Map<String, String> refs) {
		return new DagTask(id, type, dependencies, refs, id + "Out", Map.of("value", id));
	}

	private static List<DagTask> plan() {
		return List.of(query("current", 2026), query("currentAgain", 2026), query("previous", 2025),
			metric("yoy", DagPlanAdapter.YOY, List.of("current", "previous"),
				Map.of("current", "currentOut", "previous", "previousOut")),
			metric("rank", DagPlanAdapter.RANK, List.of("currentAgain"),
				Map.of("current", "currentAgainOut")),
			metric("share", DagPlanAdapter.SHARE, List.of("current"), Map.of("current", "currentOut")),
			metric("report", DagPlanAdapter.COMBINE, List.of("yoy", "rank", "share"),
				Map.of("yoy", "yoyOut", "rank", "rankOut", "share", "shareOut")));
	}

	@Test
	void sequentialParallelAndDeduplicatedRunsAgreeOnActualH2Results() throws Exception {
		try (var connection = DriverManager.getConnection(URL); var statement = connection.createStatement()) {
			statement.execute("CREATE SCHEMA IF NOT EXISTS product_db");
			statement.execute("CREATE TABLE product_db.orders(region VARCHAR(20), yr INT, amount DECIMAL(12,2))");
			statement.execute("INSERT INTO product_db.orders VALUES ('east',2026,100),('east',2026,200),"
					+ "('west',2026,100),('east',2025,200),('west',2025,50)");
		}
		System.out.println("variant,sql_calls,elapsed_ms,actual_peak,merged,successful");
		for (int repetition = 0; repetition < 2; repetition++) {
		String reference = null;
		for (String variant : List.of("sequential", "parallel", "parallel_deduplicated")) {
			List<DagTask> tasks = plan();
			int merged = 0;
			if (variant.equals("parallel_deduplicated")) {
				var optimized = DagQueryDeduplicator.deduplicate(tasks, "agent1", "datasource1", Set.of("orders"));
				tasks = optimized.tasks();
				merged = optimized.merged();
			}
			AtomicInteger sqlCalls = new AtomicInteger();
			AtomicInteger active = new AtomicInteger();
			AtomicInteger peak = new AtomicInteger();
			try (DagExecutor executor = new DagExecutor()) {
				long started = System.nanoTime();
				var result = executor.execute(tasks, DagPlanAdapter.ALLOWED_TYPES, (task, inputs) -> {
					if (DagPlanAdapter.COMBINE.equals(task.type())) {
						return JsonUtil.getObjectMapper().writeValueAsString(inputs);
					}
					if (!DagPlanAdapter.SQL_QUERY.equals(task.type())) {
						return DagMetricCalculator.calculate(task.type(), inputs);
					}
					String sql = task.parameters().get("value");
					var rejected = new SqlSafetyPolicy().validate(SqlUtil.parseGeneratedSql(sql, "h2"),
							"product_db", Set.of("orders"), URL);
					if (rejected.isPresent()) {
						throw new IllegalStateException(rejected.get());
					}
					int running = active.incrementAndGet();
					peak.accumulateAndGet(running, Math::max);
					try (var connection = DriverManager.getConnection(URL)) {
						sqlCalls.incrementAndGet();
						return JsonUtil.getObjectMapper().writeValueAsString(
								SqlExecutor.executeSqlAndReturnObject(connection, "product_db", sql));
					}
					finally {
						active.decrementAndGet();
					}
				}, variant.equals("sequential") ? 1 : 2, 10000, 64000, new AtomicBoolean(false));
				long elapsed = (System.nanoTime() - started) / 1_000_000;
				assertThat(result.status().values()).containsOnly(DagExecutor.Status.SUCCEEDED);
				assertThat(sqlCalls.get()).isEqualTo(variant.equals("parallel_deduplicated") ? 2 : 3);
				String report = result.outputs().get("reportOut");
				assertThat(report).contains("0.5000", "0.7500", "rank");
				if (reference == null) {
					reference = report;
				}
				else {
					assertThat(JsonUtil.getObjectMapper().readTree(report))
							.isEqualTo(JsonUtil.getObjectMapper().readTree(reference));
				}
				if (repetition == 1) {
					System.out.printf("%s,%d,%d,%d,%d,%s%n", variant, sqlCalls.get(), elapsed, peak.get(), merged,
							result.status().values().stream().allMatch(status -> status == DagExecutor.Status.SUCCEEDED));
				}
			}
		}
		}
	}
}
