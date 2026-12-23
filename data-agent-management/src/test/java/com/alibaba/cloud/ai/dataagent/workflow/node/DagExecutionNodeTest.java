package com.alibaba.cloud.ai.dataagent.workflow.node;

import com.alibaba.cloud.ai.dataagent.bo.DbConfigBO;
import com.alibaba.cloud.ai.dataagent.connector.DbQueryParameter;
import com.alibaba.cloud.ai.dataagent.connector.SqlExecutor;
import com.alibaba.cloud.ai.dataagent.connector.accessor.Accessor;
import com.alibaba.cloud.ai.dataagent.connector.accessor.AccessorFactory;
import com.alibaba.cloud.ai.dataagent.entity.AgentDatasource;
import com.alibaba.cloud.ai.dataagent.entity.Datasource;
import com.alibaba.cloud.ai.dataagent.service.dag.DagExecutor;
import com.alibaba.cloud.ai.dataagent.service.dag.DagRunStore;
import com.alibaba.cloud.ai.dataagent.service.dag.DagExecutionEvent;
import com.alibaba.cloud.ai.dataagent.service.dag.DagExecutionEventStream;
import com.alibaba.cloud.ai.dataagent.vo.GraphNodeResponse;
import com.alibaba.cloud.ai.dataagent.service.datasource.AgentDatasourceService;
import com.alibaba.cloud.ai.dataagent.service.datasource.DatasourceService;
import com.alibaba.cloud.ai.dataagent.service.sql.SqlSafetyPolicy;
import com.alibaba.cloud.ai.dataagent.support.GraphNodeTestSupport.NodeExecution;
import com.alibaba.cloud.ai.dataagent.util.JsonUtil;
import com.alibaba.cloud.ai.graph.OverAllState;
import com.alibaba.cloud.ai.graph.state.strategy.ReplaceStrategy;
import java.sql.DriverManager;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.springframework.http.codec.ServerSentEvent;
import reactor.core.publisher.Sinks;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.core.io.ClassPathResource;
import org.springframework.test.util.ReflectionTestUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static com.alibaba.cloud.ai.dataagent.constant.Constant.*;
import static com.alibaba.cloud.ai.dataagent.support.GraphNodeTestSupport.execute;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class DagExecutionNodeTest {

	private final DagExecutor engine = new DagExecutor();

	@AfterEach
	void close() {
		engine.close();
	}

	private static String sqlTask(String id, String sql) {
		return """
				{"task_id":"%s","tool_to_use":"DAG_SQL_QUERY","depends_on":[],"output_key":"%sOut","input_refs":{},"tool_parameters":{"sql_query":"%s"}}
				""".formatted(id, id, sql);
	}

	private static OverAllState state(String plan) {
		OverAllState state = new OverAllState();
		for (String key : List.of(AGENT_ID, PLANNER_NODE_OUTPUT, DAG_PLAN_INPUT, FINAL_ANSWER, TRACE_THREAD_ID)) {
			state.registerKeyAndStrategy(key, new ReplaceStrategy());
		}
		state.updateState(Map.of(AGENT_ID, "1", DAG_PLAN_INPUT, plan));
		return state;
	}

	@Test
	void executesTwoAuthorizedSqlTasksAgainstIsolatedH2() throws Exception {
		String url = "jdbc:h2:mem:dag_business;MODE=MySQL;DATABASE_TO_LOWER=TRUE;DATABASE_TO_UPPER=FALSE;DB_CLOSE_DELAY=-1";
		try (var connection = DriverManager.getConnection(url); var statement = connection.createStatement()) {
			statement.execute("CREATE SCHEMA IF NOT EXISTS product_db");
			statement.execute("CREATE TABLE product_db.orders(id INT)");
			statement.execute("CREATE TABLE product_db.users(id INT)");
			statement.execute("INSERT INTO product_db.orders VALUES (1),(2)");
			statement.execute("INSERT INTO product_db.users VALUES (1)");
		}
		AgentDatasourceService agentSources = mock(AgentDatasourceService.class);
		DatasourceService sources = mock(DatasourceService.class);
		AccessorFactory factory = mock(AccessorFactory.class);
		Accessor accessor = mock(Accessor.class);
		Datasource datasource = new Datasource();
		AgentDatasource active = new AgentDatasource();
		active.setDatasourceId(3);
		active.setDatasource(datasource);
		active.setSelectTables(List.of("orders", "users"));
		DbConfigBO config = DbConfigBO.builder().url(url).schema("product_db").dialectType("h2").build();
		when(agentSources.getCurrentAgentDatasource(1L)).thenReturn(active);
		when(sources.getDbConfig(datasource)).thenReturn(config);
		when(factory.getAccessorByDbConfig(config)).thenReturn(accessor);
		when(accessor.executeSqlAndReturnObject(any(), any(DbQueryParameter.class))).thenAnswer(call -> {
			DbQueryParameter query = call.getArgument(1);
			try (var connection = DriverManager.getConnection(url)) {
				return SqlExecutor.executeSqlAndReturnObject(connection, config.getSchema(), query.getSql());
			}
		});
		String plan = "{\"execution_plan\":[" + sqlTask("orders", "SELECT COUNT(*) FROM product_db.orders")
				+ "," + sqlTask("users", "SELECT COUNT(*) FROM product_db.users") + "]}";
		DagExecutionNode node = new DagExecutionNode(engine, agentSources, sources, factory, new SqlSafetyPolicy());
		var eventStream = new DagExecutionEventStream();
		Sinks.Many<ServerSentEvent<GraphNodeResponse>> sink = Sinks.many().unicast().onBackpressureBuffer();
		var events = new CopyOnWriteArrayList<DagExecutionEvent>();
		sink.asFlux().subscribe(sse -> {
			if (sse.data() != null && sse.data().getDagEvent() != null) events.add(sse.data().getDagEvent());
		});
		eventStream.register("dag-test", "1", sink);
		ReflectionTestUtils.setField(node, "dagEventStream", eventStream);
		OverAllState graphState = state(plan);
		graphState.updateState(Map.of(TRACE_THREAD_ID, "dag-test"));
		NodeExecution execution = execute(node.apply(graphState), DAG_EXECUTION_NODE);
		String answer = String.valueOf(execution.finalResult().get(FINAL_ANSWER));
		assertThat(answer).contains("ordersOut", "usersOut", "SUCCEEDED");
		var output = JsonUtil.getObjectMapper().readTree(answer).path("outputs");
		var orders = JsonUtil.getObjectMapper().readTree(output.path("ordersOut").asText());
		var users = JsonUtil.getObjectMapper().readTree(output.path("usersOut").asText());
		assertThat(orders.path("data").get(0).elements().next().asText()).isEqualTo("2");
		assertThat(users.path("data").get(0).elements().next().asText()).isEqualTo("1");
		verify(accessor, times(2)).executeSqlAndReturnObject(any(), any());
		assertThat(events).extracting(DagExecutionEvent::type).contains("PLAN_CREATED", "NODE_READY",
				"NODE_RUNNING", "NODE_SUCCEEDED", "RUN_COMPLETED");
		assertThat(events.get(0).plan()).hasSize(2);
		assertThat(events).extracting(DagExecutionEvent::eventSeq)
				.containsExactly(java.util.stream.LongStream.rangeClosed(1, events.size()).boxed().toArray(Long[]::new));
	}

	@Test
	void unsafeSqlFailsWithoutJdbcCall() throws Exception {
		AgentDatasourceService agentSources = mock(AgentDatasourceService.class);
		DatasourceService sources = mock(DatasourceService.class);
		AccessorFactory factory = mock(AccessorFactory.class);
		Accessor accessor = mock(Accessor.class);
		Datasource datasource = new Datasource();
		AgentDatasource active = new AgentDatasource();
		active.setDatasourceId(3);
		active.setDatasource(datasource);
		active.setSelectTables(List.of("orders"));
		DbConfigBO config = DbConfigBO.builder().url("jdbc:mysql://localhost/test").schema("test")
			.dialectType("mysql").build();
		when(agentSources.getCurrentAgentDatasource(1L)).thenReturn(active);
		when(sources.getDbConfig(datasource)).thenReturn(config);
		when(factory.getAccessorByDbConfig(config)).thenReturn(accessor);
		String plan = "{\"execution_plan\":[" + sqlTask("write", "DELETE FROM orders") + "]}";
		DagExecutionNode node = new DagExecutionNode(engine, agentSources, sources, factory, new SqlSafetyPolicy());
		var execution = execute(node.apply(state(plan)), DAG_EXECUTION_NODE);
		assertThat(String.valueOf(execution.finalResult().get(FINAL_ANSWER))).contains("FAILED", "safety");
		verify(accessor, never()).executeSqlAndReturnObject(any(), any());
	}

	@Test
	void graphDagNodePersistsRealH2SqlResultWhenEnabled() throws Exception {
		String file = Files.createTempDirectory("dag-node-").resolve("journal").toString().replace('\\', '/');
		String journalUrl = "jdbc:h2:file:" + file + ";MODE=MySQL;DATABASE_TO_LOWER=TRUE";
		var management = new DriverManagerDataSource(journalUrl, "sa", "");
		management.setDriverClassName("org.h2.Driver");
		new ResourceDatabasePopulator(new ClassPathResource("sql/dag-run-migration.sql")).execute(management);
		var jdbc = new JdbcTemplate(management);
		var store = new DagRunStore(jdbc, new DataSourceTransactionManager(management));
		String businessUrl = "jdbc:h2:mem:dag_durable_business;MODE=MySQL;DATABASE_TO_LOWER=TRUE;"
				+ "DATABASE_TO_UPPER=FALSE;DB_CLOSE_DELAY=-1";
		try (var connection = DriverManager.getConnection(businessUrl); var statement = connection.createStatement()) {
			statement.execute("CREATE SCHEMA IF NOT EXISTS product_db");
			statement.execute("CREATE TABLE product_db.orders(id INT)");
			statement.execute("INSERT INTO product_db.orders VALUES(1),(2)");
		}
		var agentSources = mock(AgentDatasourceService.class);
		var sources = mock(DatasourceService.class);
		var factory = mock(AccessorFactory.class);
		var accessor = mock(Accessor.class);
		var datasource = new Datasource();
		var active = new AgentDatasource();
		active.setDatasourceId(3);
		active.setDatasource(datasource);
		active.setSelectTables(List.of("orders"));
		var config = DbConfigBO.builder().url(businessUrl).schema("product_db").dialectType("h2").build();
		when(agentSources.getCurrentAgentDatasource(1L)).thenReturn(active);
		when(sources.getDbConfig(datasource)).thenReturn(config);
		when(factory.getAccessorByDbConfig(config)).thenReturn(accessor);
		when(accessor.executeSqlAndReturnObject(any(), any(DbQueryParameter.class))).thenAnswer(call -> {
			try (var connection = DriverManager.getConnection(businessUrl)) {
				return SqlExecutor.executeSqlAndReturnObject(connection, "product_db",
						((DbQueryParameter) call.getArgument(1)).getSql());
			}
		});
		String plan = "{\"execution_plan\":[" + sqlTask("orders", "SELECT COUNT(*) FROM product_db.orders") + "]}";
		var graphState = state(plan);
		graphState.registerKeyAndStrategy(TRACE_THREAD_ID, new ReplaceStrategy());
		graphState.updateState(Map.of(TRACE_THREAD_ID, "run-durable-1"));
		var node = new DagExecutionNode(engine, agentSources, sources, factory, new SqlSafetyPolicy());
		ReflectionTestUtils.setField(node, "dagRunStore", store);
		ReflectionTestUtils.setField(node, "persistenceEnabled", true);
		var result = execute(node.apply(graphState), DAG_EXECUTION_NODE);
		assertThat(String.valueOf(result.finalResult().get(FINAL_ANSWER))).contains("SUCCEEDED");
		assertThat(jdbc.queryForObject("SELECT status FROM dag_run WHERE run_id='run-durable-1'", String.class))
				.isEqualTo("SUCCEEDED");
		assertThat(jdbc.queryForObject("SELECT output_json FROM dag_task_run WHERE run_id='run-durable-1'",
				String.class)).contains("2");
	}
}
