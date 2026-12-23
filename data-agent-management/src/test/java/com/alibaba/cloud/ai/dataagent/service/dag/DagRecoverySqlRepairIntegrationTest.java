package com.alibaba.cloud.ai.dataagent.service.dag;

import com.alibaba.cloud.ai.dataagent.bo.DbConfigBO;
import com.alibaba.cloud.ai.dataagent.connector.DbQueryParameter;
import com.alibaba.cloud.ai.dataagent.connector.SqlExecutor;
import com.alibaba.cloud.ai.dataagent.connector.accessor.Accessor;
import com.alibaba.cloud.ai.dataagent.connector.accessor.AccessorFactory;
import com.alibaba.cloud.ai.dataagent.dto.schema.TableDTO;
import com.alibaba.cloud.ai.dataagent.entity.AgentDatasource;
import com.alibaba.cloud.ai.dataagent.entity.Datasource;
import com.alibaba.cloud.ai.dataagent.service.datasource.AgentDatasourceService;
import com.alibaba.cloud.ai.dataagent.service.datasource.DatasourceService;
import com.alibaba.cloud.ai.dataagent.service.nl2sql.Nl2SqlService;
import com.alibaba.cloud.ai.dataagent.service.schema.SchemaService;
import com.alibaba.cloud.ai.dataagent.service.sql.SqlSafetyPolicy;
import java.nio.file.Files;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.ai.document.Document;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.test.util.ReflectionTestUtils;
import reactor.core.publisher.Flux;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class DagRecoverySqlRepairIntegrationTest {
	@Test
	void interruptedRunRepairsOnlyFailedSqlWithPersistedBudget() throws Exception {
		String file = Files.createTempDirectory("dag-repair-recovery-").resolve("journal")
				.toAbsolutePath().toString().replace('\\', '/');
		String url = "jdbc:h2:file:" + file + ";MODE=MySQL;DATABASE_TO_LOWER=TRUE;DATABASE_TO_UPPER=FALSE";
		var management = new DriverManagerDataSource(url, "sa", "");
		new ResourceDatabasePopulator(new ClassPathResource("sql/dag-run-migration.sql")).execute(management);
		var jdbc = new JdbcTemplate(management);
		jdbc.execute("CREATE SCHEMA product_db");
		jdbc.execute("CREATE TABLE product_db.orders(amount DECIMAL(12,2))");
		jdbc.execute("INSERT INTO product_db.orders VALUES (12.50)");
		var store = new DagRunStore(jdbc, new DataSourceTransactionManager(management));
		String runId = UUID.randomUUID().toString();
		var task = new DagTask("sales", DagPlanAdapter.SQL_QUERY, List.of(), Map.of(), "salesOut",
				Map.of("value", "SELECT '上海' AS region, missing AS sales FROM product_db.orders",
						"metric", "sales", "dimensions", "region", "filters", "none", "time_range", "2025",
						"result_semantics", "region sales"));
		var scope = new DagRunStore.Scope("owner-1", "1", "3", Set.of("orders"), null);
		store.begin(runId, scope, List.of(task), Duration.ofHours(1), Duration.ofMinutes(1));
		assertThat(store.interrupt(runId, scope)).isTrue();
		var sources = mock(AgentDatasourceService.class);
		var configs = mock(DatasourceService.class);
		var factory = mock(AccessorFactory.class);
		var schema = mock(SchemaService.class);
		var model = mock(Nl2SqlService.class);
		var accessor = mock(Accessor.class);
		AgentDatasource active = new AgentDatasource(); active.setAgentId(1L); active.setDatasourceId(3);
		active.setDatasource(new Datasource()); active.setSelectTables(List.of("orders"));
		DbConfigBO config = DbConfigBO.builder().url(url).schema("product_db").dialectType("h2").build();
		when(sources.getCurrentAgentDatasource(1L)).thenReturn(active);
		when(configs.getDbConfig(active.getDatasource())).thenReturn(config);
		when(factory.getAccessorByDbConfig(config)).thenReturn(accessor);
		AtomicInteger sqlCalls = new AtomicInteger();
		when(accessor.executeSqlAndReturnObject(any(), any(DbQueryParameter.class))).thenAnswer(call -> {
			sqlCalls.incrementAndGet();
			DbQueryParameter query = call.getArgument(1);
			try (var connection = DriverManager.getConnection(url, "sa", "")) {
				return SqlExecutor.executeSqlAndReturnObject(connection, "product_db", query.getSql());
			}
		});
		when(schema.getTableDocuments(eq(3), anyList())).thenReturn(List.of(new Document("orders", Map.of("name", "orders"))));
		when(schema.getColumnDocumentsByTableName(eq(3), anyList())).thenReturn(List.of());
		doAnswer(call -> {
			var dto = (com.alibaba.cloud.ai.dataagent.dto.schema.SchemaDTO) call.getArgument(3);
			var table = new TableDTO(); table.setName("orders"); dto.setTable(List.of(table));
			return null;
		}).when(schema).buildSchemaFromDocuments(anyString(), anyList(), anyList(), any());
		String fixed = "SELECT '上海' AS region, amount AS sales FROM product_db.orders";
		when(model.generateSql(any())).thenReturn(Flux.just(fixed));
		when(model.sqlTrim(fixed)).thenReturn(fixed);
		try (var executor = new DagExecutor()) {
			var recovery = new DagRecoveryService(store, executor, sources, configs, factory,
					new SqlSafetyPolicy(), new DagCancellationRegistry());
			ReflectionTestUtils.setField(recovery, "schemaService", schema);
			ReflectionTestUtils.setField(recovery, "nl2SqlService", model);
			ReflectionTestUtils.setField(recovery, "enabled", true);
			ReflectionTestUtils.setField(recovery, "sqlLocalRepairEnabled", true);
			ReflectionTestUtils.setField(recovery, "timeoutMillis", 10_000L);
			ReflectionTestUtils.setField(recovery, "parallelLimit", 1);
			ReflectionTestUtils.setField(recovery, "maxResultCharacters", 64_000);
			var result = recovery.resume(runId, "owner-1", 1L, null);
			assertThat(result.status().get("sales")).isEqualTo(DagExecutor.Status.SUCCEEDED);
			assertThat(result.outputs().get("salesOut")).contains("12.50");
			assertThat(sqlCalls.get()).isEqualTo(2);
			assertThat(jdbc.queryForObject("SELECT model_calls FROM dag_run WHERE run_id=?", Integer.class, runId))
					.isEqualTo(1);
			assertThatThrownBy(() -> recovery.resume(runId, "owner-1", 1L, null))
					.hasMessageContaining("terminal");
		}
	}
}
