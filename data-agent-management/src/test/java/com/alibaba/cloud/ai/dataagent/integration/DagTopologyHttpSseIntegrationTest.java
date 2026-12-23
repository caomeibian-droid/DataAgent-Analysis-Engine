package com.alibaba.cloud.ai.dataagent.integration;

import com.alibaba.cloud.ai.dataagent.bo.DbConfigBO;
import com.alibaba.cloud.ai.dataagent.connector.DbQueryParameter;
import com.alibaba.cloud.ai.dataagent.connector.SqlExecutor;
import com.alibaba.cloud.ai.dataagent.connector.accessor.Accessor;
import com.alibaba.cloud.ai.dataagent.connector.accessor.AccessorFactory;
import com.alibaba.cloud.ai.dataagent.controller.GraphController;
import com.alibaba.cloud.ai.dataagent.entity.AgentDatasource;
import com.alibaba.cloud.ai.dataagent.entity.Datasource;
import com.alibaba.cloud.ai.dataagent.service.dag.DagExecutionEventStream;
import com.alibaba.cloud.ai.dataagent.service.dag.DagExecutor;
import com.alibaba.cloud.ai.dataagent.service.datasource.AgentDatasourceService;
import com.alibaba.cloud.ai.dataagent.service.datasource.DatasourceService;
import com.alibaba.cloud.ai.dataagent.service.graph.GraphService;
import com.alibaba.cloud.ai.dataagent.service.sql.SqlSafetyPolicy;
import com.alibaba.cloud.ai.dataagent.vo.GraphNodeResponse;
import com.alibaba.cloud.ai.dataagent.workflow.node.DagExecutionNode;
import com.alibaba.cloud.ai.graph.OverAllState;
import com.alibaba.cloud.ai.graph.state.strategy.ReplaceStrategy;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.test.util.ReflectionTestUtils;
import reactor.core.publisher.Sinks;

import static com.alibaba.cloud.ai.dataagent.constant.Constant.*;
import static com.alibaba.cloud.ai.dataagent.support.GraphNodeTestSupport.execute;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/** Controlled plan and real H2 DAG execution through a real TCP HTTP/SSE Controller. */
class DagTopologyHttpSseIntegrationTest {
	@org.springframework.context.annotation.Configuration
	@org.springframework.web.reactive.config.EnableWebFlux
	static class WebConfig { }

	@Test @Timeout(35)
	void realDagNodeStreamsPlanAndTaskTransitionsOverHttp() throws Exception {
		String url = "jdbc:h2:mem:dag_http_" + UUID.randomUUID()
				+ ";MODE=MySQL;DATABASE_TO_LOWER=TRUE;DATABASE_TO_UPPER=FALSE;DB_CLOSE_DELAY=-1";
		try (var keepAlive = DriverManager.getConnection(url); var statement = keepAlive.createStatement();
				var executor = new DagExecutor()) {
			statement.execute("CREATE SCHEMA product_db");
			statement.execute("CREATE TABLE product_db.orders(id INT)");
			statement.execute("INSERT INTO product_db.orders VALUES(1),(2)");
			var agentSources = mock(AgentDatasourceService.class);
			var datasources = mock(DatasourceService.class);
			var accessors = mock(AccessorFactory.class);
			var accessor = mock(Accessor.class);
			var source = new Datasource();
			var active = new AgentDatasource();
			active.setDatasourceId(3);
			active.setDatasource(source);
			active.setSelectTables(List.of("orders"));
			var config = DbConfigBO.builder().url(url).schema("product_db").dialectType("h2").build();
			when(agentSources.getCurrentAgentDatasource(1L)).thenReturn(active);
			when(datasources.getDbConfig(source)).thenReturn(config);
			when(accessors.getAccessorByDbConfig(config)).thenReturn(accessor);
			AtomicInteger jdbcCalls = new AtomicInteger();
			when(accessor.executeSqlAndReturnObject(any(), any(DbQueryParameter.class))).thenAnswer(call -> {
				jdbcCalls.incrementAndGet();
				try (var connection = DriverManager.getConnection(url)) {
					return SqlExecutor.executeSqlAndReturnObject(connection, "product_db",
							((DbQueryParameter) call.getArgument(1)).getSql());
				}
			});
			var events = new DagExecutionEventStream();
			var node = new DagExecutionNode(executor, agentSources, datasources, accessors, new SqlSafetyPolicy());
			ReflectionTestUtils.setField(node, "dagEventStream", events);
			var service = mock(GraphService.class);
			doAnswer(call -> {
				Sinks.Many<ServerSentEvent<GraphNodeResponse>> sink = call.getArgument(0);
				String runId = "controlled-http-run";
				events.register(runId, "1", sink);
				java.util.concurrent.CompletableFuture.runAsync(() -> {
				try {
				OverAllState state = new OverAllState();
				for (String key : List.of(AGENT_ID, DAG_PLAN_INPUT, TRACE_THREAD_ID, FINAL_ANSWER))
					state.registerKeyAndStrategy(key, new ReplaceStrategy());
				String plan = """
						{"execution_plan":[{"task_id":"orders","tool_to_use":"DAG_SQL_QUERY", "depends_on":[],
						"output_key":"ordersOut","input_refs":{},"tool_parameters":{"sql_query":"SELECT COUNT(*) AS total FROM product_db.orders"}}]}
						""";
				state.updateState(Map.of(AGENT_ID, "1", DAG_PLAN_INPUT, plan, TRACE_THREAD_ID, runId));
				execute(node.apply(state), DAG_EXECUTION_NODE);
				sink.tryEmitNext(ServerSentEvent.builder(GraphNodeResponse.complete("1", runId))
						.event(STREAM_EVENT_COMPLETE).build());
				sink.tryEmitComplete();
				}
				catch (Exception failure) { sink.tryEmitError(failure); }
				finally { events.unregister(runId); }
				});
				return null;
			}).when(service).graphStreamProcess(any(), any());
			var context = new AnnotationConfigApplicationContext();
			reactor.netty.DisposableServer server = null;
			try {
				context.register(WebConfig.class);
				context.registerBean(GraphController.class, () -> new GraphController(service));
				context.refresh();
				var adapter = new org.springframework.http.server.reactive.ReactorHttpHandlerAdapter(
						org.springframework.web.server.adapter.WebHttpHandlerBuilder.applicationContext(context).build());
				server = reactor.netty.http.server.HttpServer.create().host("127.0.0.1").port(0)
						.handle(adapter).bindNow();
				String endpoint = "http://127.0.0.1:" + server.port()
						+ "/api/stream/search?agentId=1&conversationId=controlled&query=orders";
				var request = HttpRequest.newBuilder(URI.create(endpoint)).timeout(Duration.ofSeconds(15))
						.header("Accept", "text/event-stream").GET().build();
				var response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
				assertThat(response.statusCode()).isEqualTo(200);
				String wire = response.body();
				assertThat(wire).contains("PLAN_CREATED", "NODE_READY", "NODE_RUNNING",
						"NODE_SUCCEEDED", "RUN_COMPLETED", "event:complete");
				assertThat(wire).doesNotContain("SELECT COUNT", "jdbc:h2:");
				assertThat(jdbcCalls).hasValue(1);
			}
			finally {
				if (server != null) server.disposeNow();
				context.close();
			}
		}
	}
}
