package com.alibaba.cloud.ai.dataagent.service.dag;

import com.alibaba.cloud.ai.dataagent.connector.SqlExecutor;
import com.alibaba.cloud.ai.dataagent.service.sql.SqlSafetyPolicy;
import com.alibaba.cloud.ai.dataagent.util.JsonUtil;
import com.alibaba.cloud.ai.dataagent.util.SqlUtil;
import java.sql.DriverManager;
import java.nio.file.Files;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

import static org.assertj.core.api.Assertions.*;

class DagRunStoreTest {

	private record Fixture(DagRunStore store, JdbcTemplate jdbc, String url) { }

	private Fixture fixture() throws Exception {
		var file = Files.createTempDirectory("dag-run-").resolve("journal");
		String url = "jdbc:h2:file:" + file.toAbsolutePath().toString().replace('\\', '/')
				+ ";MODE=MySQL;DATABASE_TO_LOWER=TRUE;DATABASE_TO_UPPER=FALSE";
		var dataSource = new DriverManagerDataSource(url, "sa", "");
		dataSource.setDriverClassName("org.h2.Driver");
		new ResourceDatabasePopulator(new ClassPathResource("sql/dag-run-migration.sql")).execute(dataSource);
		return new Fixture(new DagRunStore(new JdbcTemplate(dataSource), new DataSourceTransactionManager(dataSource)),
				new JdbcTemplate(dataSource), url);
	}

	private static List<DagTask> plan() {
		return List.of(new DagTask("query", DagPlanAdapter.SQL_QUERY, List.of(), Map.of(), "queryOut",
				Map.of("value", "SELECT 1")),
			new DagTask("report", DagPlanAdapter.COMBINE, List.of("query"), Map.of("source", "queryOut"),
					"reportOut", Map.of("value", "report")));
	}

	private static DagRunStore.Scope scope(String version) {
		return new DagRunStore.Scope("owner-1", "agent-1", "source-1", Set.of("orders"), version);
	}

	private static String realQuery(Fixture fixture) throws Exception {
		String sql = "SELECT COUNT(*) AS sales FROM product_db.orders";
		assertThat(new SqlSafetyPolicy().validate(SqlUtil.parseGeneratedSql(sql, "h2"),
				"product_db", Set.of("orders"), fixture.url())).isEmpty();
		try (var connection = DriverManager.getConnection(fixture.url(), "sa", "")) {
			return JsonUtil.getObjectMapper().writeValueAsString(
					SqlExecutor.executeSqlAndReturnObject(connection, "product_db", sql));
		}
	}

	@Test
	void modelBudgetSurvivesNewStoreAndResume() throws Exception {
		Fixture fixture = fixture();
		String runId = UUID.randomUUID().toString();
		var first = fixture.store.begin(runId, scope("v1"), plan(), Duration.ofHours(1), Duration.ofMinutes(2));
		assertThat(fixture.store.tryAcquireModelCall(first, 2)).isTrue();
		fixture.store.finish(first, false);
		var dataSource = new DriverManagerDataSource(fixture.url, "sa", "");
		var restarted = new DagRunStore(new JdbcTemplate(dataSource), new DataSourceTransactionManager(dataSource));
		var resumed = restarted.resume(runId, scope("v1"), Duration.ofMinutes(2));
		assertThat(restarted.tryAcquireModelCall(resumed, 2)).isTrue();
		assertThat(restarted.tryAcquireModelCall(resumed, 2)).isFalse();
		assertThat(fixture.jdbc.queryForObject("SELECT model_calls FROM dag_run WHERE run_id=?", Integer.class, runId))
				.isEqualTo(2);
	}

	@Test
	void changedColumnGrantRejectsResumeBeforeNodeExecution() throws Exception {
		Fixture fixture = fixture();
		String runId = UUID.randomUUID().toString();
		var original = new DagRunStore.Scope("owner-1", "agent-1", "source-1",
				Set.of("orders", "@column-policy-enabled", "orders.id"), "v1");
		fixture.store.begin(runId, original, plan(), Duration.ofHours(1), Duration.ofMinutes(1));
		fixture.store.interrupt(runId, original);
		var changed = new DagRunStore.Scope("owner-1", "agent-1", "source-1",
				Set.of("orders", "@column-policy-enabled"), "v1");
		assertThatThrownBy(() -> fixture.store.resume(runId, changed, Duration.ofMinutes(1)))
				.isInstanceOf(SecurityException.class).hasMessageContaining("authorization");
	}

	@Test
	void persistedResultSurvivesNewStoreAndSkipsCompletedQuery() throws Exception {
		Fixture fixture = fixture();
		fixture.jdbc.execute("CREATE SCHEMA product_db");
		fixture.jdbc.execute("CREATE TABLE product_db.orders(id INT PRIMARY KEY)");
		fixture.jdbc.execute("INSERT INTO product_db.orders VALUES(1),(2)");
		String runId = UUID.randomUUID().toString();
		var lease = fixture.store.begin(runId, scope("snapshot-1"), plan(), Duration.ofHours(1), Duration.ofMinutes(2));
		AtomicInteger queries = new AtomicInteger();
		try (var executor = new DagExecutor()) {
			var failed = executor.execute(plan(), DagPlanAdapter.ALLOWED_TYPES, (task, inputs) -> {
				if (task.id().equals("query")) {
					queries.incrementAndGet();
					return realQuery(fixture);
				}
				throw new java.sql.SQLTransientConnectionException("temporary");
			}, 1, 5000, 100, new java.util.concurrent.atomic.AtomicBoolean(), Map.of(), fixture.store.listener(lease));
			assertThat(failed.status().get("report")).isEqualTo(DagExecutor.Status.FAILED);
			fixture.store.finish(lease, false);
		}
		fixture.jdbc.update("UPDATE dag_task_run SET retry_after=DATEADD('SECOND',-1,CURRENT_TIMESTAMP) "
				+ "WHERE run_id=? AND task_id='report'", runId);
		var dataSource = new DriverManagerDataSource(fixture.url, "sa", "");
		var restarted = new DagRunStore(new JdbcTemplate(dataSource), new DataSourceTransactionManager(dataSource));
		var resumed = restarted.resume(runId, scope("snapshot-1"), Duration.ofMinutes(2));
		assertThat(resumed.reusableOutputs()).containsKey("queryOut");
		long recoveryStarted = System.nanoTime();
		try (var executor = new DagExecutor()) {
			var completed = executor.execute(resumed.tasks(), DagPlanAdapter.ALLOWED_TYPES, (task, inputs) -> {
				if (task.id().equals("query")) queries.incrementAndGet();
				return task.id().equals("report") ? inputs.get("source") : realQuery(fixture);
			}, 1, 5000, 100, new java.util.concurrent.atomic.AtomicBoolean(), resumed.reusableOutputs(),
					restarted.listener(resumed));
			assertThat(completed.outputs().get("reportOut")).isEqualTo(resumed.reusableOutputs().get("queryOut"));
			assertThat(queries).hasValue(1);
			restarted.finish(resumed, true);
		}
		long recoveryMillis = (System.nanoTime() - recoveryStarted) / 1_000_000;
		AtomicInteger fullQueryCalls = new AtomicInteger();
		long fullStarted = System.nanoTime();
		try (var executor = new DagExecutor()) {
			var full = executor.execute(plan(), DagPlanAdapter.ALLOWED_TYPES, (task, inputs) -> {
				if (task.id().equals("query")) {
					fullQueryCalls.incrementAndGet();
					return realQuery(fixture);
				}
				return inputs.get("source");
			}, 1, 5000, 100, new java.util.concurrent.atomic.AtomicBoolean());
			assertThat(full.outputs().get("reportOut")).isEqualTo(resumed.reusableOutputs().get("queryOut"));
		}
		long fullMillis = (System.nanoTime() - fullStarted) / 1_000_000;
		assertThat(fullQueryCalls).hasValue(1);
		System.out.printf("durable_resume_h2,reused=%d,new_sql_tasks=%d,full_sql_tasks=%d,"
				+ "recovery_ms=%d,full_ms=%d%n", resumed.reused(), queries.get() - 1,
				fullQueryCalls.get(), recoveryMillis, fullMillis);
	}

	@Test
	void unknownDataVersionForcesQueryAndDependentReexecution() throws Exception {
		Fixture fixture = fixture();
		String runId = UUID.randomUUID().toString();
		var lease = fixture.store.begin(runId, scope(null), plan(), Duration.ofHours(1), Duration.ofMinutes(2));
		var listener = fixture.store.listener(lease);
		listener.started(plan().get(0));
		listener.succeeded(plan().get(0), "old-data");
		fixture.store.finish(lease, false);
		var resumed = fixture.store.resume(runId, scope(null), Duration.ofMinutes(2));
		assertThat(resumed.reusableOutputs()).isEmpty();
		assertThat(fixture.jdbc.queryForObject("SELECT status FROM dag_task_run WHERE run_id=? AND task_id='query'",
				String.class, runId)).isEqualTo("PENDING");
	}

	@Test
	void oneConcurrentResumeWinsAndOldEpochCannotCommit() throws Exception {
		Fixture fixture = fixture();
		String runId = UUID.randomUUID().toString();
		var first = fixture.store.begin(runId, scope("v1"), plan(), Duration.ofHours(1), Duration.ofMinutes(2));
		fixture.jdbc.update("UPDATE dag_run SET lease_until=DATEADD('SECOND',-1,CURRENT_TIMESTAMP) WHERE run_id=?", runId);
		var start = new CountDownLatch(1);
		AtomicInteger acquired = new AtomicInteger();
		var pool = Executors.newFixedThreadPool(2);
		try {
			var tasks = java.util.stream.IntStream.range(0, 2).mapToObj(i -> pool.submit(() -> {
				start.await();
				try { fixture.store.resume(runId, scope("v1"), Duration.ofMinutes(2)); acquired.incrementAndGet(); }
				catch (IllegalStateException expected) { }
				return null;
			})).toList();
			start.countDown();
			for (var task : tasks) task.get();
		}
		finally {
			pool.shutdownNow();
		}
		assertThat(acquired).hasValue(1);
		assertThatThrownBy(() -> fixture.store.listener(first).started(plan().get(0)))
				.isInstanceOf(IllegalStateException.class);
	}

	@Test
	void cancellationExpiryAndOwnershipAreEnforced() throws Exception {
		Fixture fixture = fixture();
		String runId = UUID.randomUUID().toString();
		var lease = fixture.store.begin(runId, scope("v1"), plan(), Duration.ofHours(1), Duration.ofMinutes(2));
		assertThatThrownBy(() -> fixture.store.status(runId,
				new DagRunStore.Scope("other", "agent-1", "source-1", Set.of("orders"), "v1")))
				.isInstanceOf(SecurityException.class);
		assertThat(fixture.store.cancel(runId, scope("v1"))).isTrue();
		assertThatThrownBy(() -> fixture.store.listener(lease).started(plan().get(0)))
				.isInstanceOf(IllegalStateException.class);
		assertThatThrownBy(() -> fixture.store.resume(runId, scope("v1"), Duration.ofMinutes(2)))
				.isInstanceOf(IllegalStateException.class);
		String second = UUID.randomUUID().toString();
		fixture.store.begin(second, scope("v1"), plan(), Duration.ofHours(1), Duration.ofMinutes(2));
		fixture.jdbc.update("UPDATE dag_run SET expires_at=DATEADD('SECOND',-1,CURRENT_TIMESTAMP),status='FAILED' "
				+ "WHERE run_id=?", second);
		assertThatThrownBy(() -> fixture.store.resume(second, scope("v1"), Duration.ofMinutes(2)))
				.isInstanceOf(IllegalStateException.class);
	}

	@Test
	void lateResultCannotOverwriteNewEpochOrCancelledRun() throws Exception {
		Fixture fixture = fixture();
		String runId = UUID.randomUUID().toString();
		var first = fixture.store.begin(runId, scope("v1"), plan(), Duration.ofHours(1), Duration.ofMinutes(2));
		fixture.store.listener(first).started(plan().get(0));
		fixture.jdbc.update("UPDATE dag_run SET lease_until=DATEADD('SECOND',-1,CURRENT_TIMESTAMP) WHERE run_id=?", runId);
		var second = fixture.store.resume(runId, scope("v1"), Duration.ofMinutes(2));
		assertThatThrownBy(() -> fixture.store.listener(first).succeeded(plan().get(0), "stale"))
				.isInstanceOf(IllegalStateException.class);
		fixture.store.listener(second).started(plan().get(0));
		fixture.store.listener(second).succeeded(plan().get(0), "fresh");
		assertThat(fixture.jdbc.queryForObject("SELECT output_json FROM dag_task_run WHERE run_id=? AND task_id='query'",
				String.class, runId)).isEqualTo("fresh");
		assertThat(fixture.store.cancel(runId, scope("v1"))).isTrue();
		assertThatThrownBy(() -> fixture.store.finish(second, true)).isInstanceOf(IllegalStateException.class);
	}

	@Test
	void failedOutputWriteNeverCommitsSucceededState() throws Exception {
		Fixture fixture = fixture();
		String runId = UUID.randomUUID().toString();
		var lease = fixture.store.begin(runId, scope("v1"), plan(), Duration.ofHours(1), Duration.ofMinutes(2));
		fixture.store.listener(lease).started(plan().get(0));
		fixture.jdbc.execute("ALTER TABLE dag_task_run ADD CONSTRAINT output_limit CHECK (LENGTH(output_json)<4)");
		assertThatThrownBy(() -> fixture.store.listener(lease).succeeded(plan().get(0), "too-long"))
				.isInstanceOf(org.springframework.dao.DataAccessException.class);
		assertThat(fixture.jdbc.queryForObject("SELECT status FROM dag_task_run WHERE run_id=? AND task_id='query'",
				String.class, runId)).isEqualTo("RUNNING");
		assertThat(fixture.jdbc.queryForObject("SELECT output_json FROM dag_task_run WHERE run_id=? AND task_id='query'",
				String.class, runId)).isNull();
	}

	@Test
	void changedAuthorizationAndRetryLimitBlockResume() throws Exception {
		Fixture fixture = fixture();
		String runId = UUID.randomUUID().toString();
		var lease = fixture.store.begin(runId, scope("v1"), plan(), Duration.ofHours(1), Duration.ofMinutes(2));
		fixture.store.finish(lease, false);
		assertThatThrownBy(() -> fixture.store.resume(runId,
				new DagRunStore.Scope("owner-1", "agent-1", "source-1", Set.of("other"), "v1"),
				Duration.ofMinutes(2))).isInstanceOf(SecurityException.class);
		fixture.jdbc.update("UPDATE dag_task_run SET status='FAILED',error_category='TRANSIENT',attempts=3 "
				+ "WHERE run_id=? AND task_id='query'", runId);
		assertThatThrownBy(() -> fixture.store.resume(runId, scope("v1"), Duration.ofMinutes(2)))
				.isInstanceOf(IllegalStateException.class).hasMessageContaining("not retryable");
	}

	@Test
	void disconnectInterruptsButVerifiedCancelIsTerminal() throws Exception {
		Fixture fixture = fixture();
		var registry = new DagCancellationRegistry();
		String disconnected = UUID.randomUUID().toString();
		fixture.store.begin(disconnected, scope("v1"), plan(), Duration.ofHours(1), Duration.ofMinutes(2));
		var signal = registry.register(disconnected, fixture.store, scope("v1"));
		registry.disconnect(disconnected);
		assertThat(signal.get()).isTrue();
		assertThat(fixture.store.status(disconnected, scope("v1")).get("status")).isEqualTo("INTERRUPTED");
		registry.unregister(disconnected, signal);
		var resumed = fixture.store.resume(disconnected, scope("v1"), Duration.ofMinutes(2));
		assertThat(resumed.epoch()).isEqualTo(3);
		String cancelled = UUID.randomUUID().toString();
		fixture.store.begin(cancelled, scope("v1"), plan(), Duration.ofHours(1), Duration.ofMinutes(2));
		var cancelledSignal = registry.register(cancelled, fixture.store, scope("v1"));
		assertThat(registry.cancel(cancelled,
				new DagRunStore.Scope("someone-else", "agent-1", "source-1", Set.of("orders"), "v1")))
				.isFalse();
		assertThat(cancelledSignal.get()).isFalse();
		assertThat(registry.cancel(cancelled, scope("v1"))).isTrue();
		assertThat(registry.cancel(cancelled, scope("v1"))).isFalse();
		assertThat(cancelledSignal.get()).isTrue();
		assertThat(fixture.store.status(cancelled, scope("v1")).get("status")).isEqualTo("CANCELLED");
		assertThat(String.valueOf(fixture.store.status(cancelled, scope("v1")).get("nodes")))
				.doesNotContain("output_json", "SELECT", "error_message");
		assertThatThrownBy(() -> fixture.store.resume(cancelled, scope("v1"), Duration.ofMinutes(2)))
				.isInstanceOf(IllegalStateException.class);
	}

	@Test
	void cancellingRunningTaskPreventsDownstreamDispatch() throws Exception {
		Fixture fixture = fixture();
		String runId = UUID.randomUUID().toString();
		var lease = fixture.store.begin(runId, scope("v1"), plan(), Duration.ofHours(1), Duration.ofMinutes(2));
		var registry = new DagCancellationRegistry();
		var cancelled = registry.register(runId, fixture.store, scope("v1"));
		var started = new CountDownLatch(1);
		var release = new CountDownLatch(1);
		AtomicInteger downstream = new AtomicInteger();
		var executor = new DagExecutor();
		var coordinator = Executors.newSingleThreadExecutor();
		try {
			var future = coordinator.submit(() -> executor.execute(plan(), DagPlanAdapter.ALLOWED_TYPES,
					(task, inputs) -> {
						if (task.id().equals("query")) {
							started.countDown();
							release.await();
							return "late";
						}
						downstream.incrementAndGet();
						return "report";
					}, 1, 5000, 100, cancelled, Map.of(), fixture.store.listener(lease)));
			assertThat(started.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
			assertThat(registry.cancel(runId, scope("v1"))).isTrue();
			release.countDown();
			assertThat(future.get(5, java.util.concurrent.TimeUnit.SECONDS).status().get("report"))
					.isEqualTo(DagExecutor.Status.CANCELLED);
			assertThat(downstream).hasValue(0);
			assertThat(fixture.store.status(runId, scope("v1")).get("status")).isEqualTo("CANCELLED");
		}
		finally {
			release.countDown();
			coordinator.shutdownNow();
			executor.close();
		}
	}

	@Test
	void expiredRunAndItsNodeOutputsAreActuallyPurged() throws Exception {
		Fixture fixture = fixture();
		String runId = UUID.randomUUID().toString();
		fixture.store.begin(runId, scope("v1"), plan(), Duration.ofHours(1), Duration.ofMinutes(2));
		fixture.jdbc.update("UPDATE dag_run SET expires_at=DATEADD('SECOND',-1,CURRENT_TIMESTAMP) WHERE run_id=?",
				runId);
		assertThat(fixture.store.purgeExpired(10)).isEqualTo(1);
		assertThat(fixture.jdbc.queryForObject("SELECT COUNT(*) FROM dag_run WHERE run_id=?", Integer.class, runId))
				.isZero();
		assertThat(fixture.jdbc.queryForObject("SELECT COUNT(*) FROM dag_task_run WHERE run_id=?", Integer.class,
				runId)).isZero();
	}

	@Test
	void repeatedRecoveryCostShowsStorePhasesAndControlledWorkBoundary() throws Exception {
		Fixture fixture = fixture();
		for (int iteration = 0; iteration < 7; iteration++) {
			String runId = UUID.randomUUID().toString();
			var first = fixture.store.begin(runId, scope("fixed-fixture-v1"), plan(),
					Duration.ofHours(1), Duration.ofMinutes(2));
			fixture.store.listener(first).started(plan().get(0));
			fixture.store.listener(first).succeeded(plan().get(0), "expensive-query-output");
			fixture.store.finish(first, false);
			long resumeStart = System.nanoTime();
			var lease = fixture.store.resume(runId, scope("fixed-fixture-v1"), Duration.ofMinutes(2));
			long storeNanos = System.nanoTime() - resumeStart;
			long dispatchStart = System.nanoTime();
			long scheduleNanos;
			try (var executor = new DagExecutor()) {
				var result = executor.execute(lease.tasks(), DagPlanAdapter.ALLOWED_TYPES, (task, inputs) -> {
					if (task.id().equals("query")) throw new AssertionError("Completed query was rerun");
					return inputs.get("source");
				}, 1, 5000, 100, new java.util.concurrent.atomic.AtomicBoolean(), lease.reusableOutputs(),
						fixture.store.listener(lease));
				assertThat(result.outputs().get("reportOut")).isEqualTo("expensive-query-output");
				scheduleNanos = System.nanoTime() - dispatchStart;
				fixture.store.finish(lease, true);
			}
			long recoveryNanos = System.nanoTime() - dispatchStart;
			long fullStart = System.nanoTime();
			try (var executor = new DagExecutor()) {
				var result = executor.execute(plan(), DagPlanAdapter.ALLOWED_TYPES, (task, inputs) -> {
					if (task.id().equals("query")) {
						Thread.sleep(100); // Controlled cost model, not a model or database latency.
						return "expensive-query-output";
					}
					return inputs.get("source");
				}, 1, 5000, 100, new java.util.concurrent.atomic.AtomicBoolean());
				assertThat(result.outputs().get("reportOut")).isEqualTo("expensive-query-output");
			}
			long fullNanos = System.nanoTime() - fullStart;
			if (iteration >= 2) {
				System.out.printf("resume_cost_controlled,%d,store_ms=%d,run_read_us=%d,decode_us=%d,"
						+ "scope_us=%d,nodes_read_us=%d,claim_us=%d,schedule_ms=%d,finish_ms=%d,"
						+ "full_ms=%d,reused=%d%n", iteration - 1,
						storeNanos / 1_000_000, lease.resumePhaseNanos().get("run_read") / 1_000,
						lease.resumePhaseNanos().get("plan_decode") / 1_000,
						lease.resumePhaseNanos().get("scope_check") / 1_000,
						lease.resumePhaseNanos().get("nodes_read") / 1_000,
						lease.resumePhaseNanos().get("claim_and_reuse") / 1_000,
						scheduleNanos / 1_000_000, (recoveryNanos - scheduleNanos) / 1_000_000,
						fullNanos / 1_000_000, lease.reused());
			}
		}
	}

	@Test
	void expensiveControlledTaskShowsWhenReuseCanPayForJournalCost() throws Exception {
		Fixture fixture = fixture();
		for (int iteration = 0; iteration < 5; iteration++) {
			String runId = UUID.randomUUID().toString();
			var first = fixture.store.begin(runId, scope("fixed-fixture-v1"), plan(),
					Duration.ofHours(1), Duration.ofMinutes(2));
			fixture.store.listener(first).started(plan().get(0));
			fixture.store.listener(first).succeeded(plan().get(0), "expensive-query-output");
			fixture.store.finish(first, false);
			long recoveryStart = System.nanoTime();
			var lease = fixture.store.resume(runId, scope("fixed-fixture-v1"), Duration.ofMinutes(2));
			try (var executor = new DagExecutor()) {
				var result = executor.execute(lease.tasks(), DagPlanAdapter.ALLOWED_TYPES,
						(task, inputs) -> task.id().equals("report") ? inputs.get("source") : "unexpected",
						1, 5000, 100, new java.util.concurrent.atomic.AtomicBoolean(),
						lease.reusableOutputs(), fixture.store.listener(lease));
				assertThat(result.outputs().get("reportOut")).isEqualTo("expensive-query-output");
				fixture.store.finish(lease, true);
			}
			long recoveryMillis = (System.nanoTime() - recoveryStart) / 1_000_000;
			long fullStart = System.nanoTime();
			try (var executor = new DagExecutor()) {
				var full = executor.execute(plan(), DagPlanAdapter.ALLOWED_TYPES, (task, inputs) -> {
					if (task.id().equals("query")) {
						Thread.sleep(800); // Controlled latency only; no external model call.
						return "expensive-query-output";
					}
					return inputs.get("source");
				}, 1, 5000, 100, new java.util.concurrent.atomic.AtomicBoolean());
				assertThat(full.outputs().get("reportOut")).isEqualTo("expensive-query-output");
			}
			long fullMillis = (System.nanoTime() - fullStart) / 1_000_000;
			if (iteration >= 2) {
				System.out.printf("resume_cost_controlled_800ms,%d,recovery_ms=%d,full_ms=%d,reused=%d%n",
						iteration - 1, recoveryMillis, fullMillis, lease.reused());
			}
		}
	}
}
