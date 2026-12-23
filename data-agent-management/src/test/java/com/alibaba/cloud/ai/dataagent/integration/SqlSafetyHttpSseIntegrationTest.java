/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.alibaba.cloud.ai.dataagent.integration;

import java.sql.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import com.alibaba.cloud.ai.dataagent.bo.DbConfigBO;
import com.alibaba.cloud.ai.dataagent.common.TestFixtures;
import com.alibaba.cloud.ai.dataagent.connector.*;
import com.alibaba.cloud.ai.dataagent.connector.accessor.Accessor;
import com.alibaba.cloud.ai.dataagent.entity.*;
import com.alibaba.cloud.ai.dataagent.properties.DataAgentProperties;
import com.alibaba.cloud.ai.dataagent.service.datasource.AgentDatasourceService;
import com.alibaba.cloud.ai.dataagent.service.llm.LlmService;
import com.alibaba.cloud.ai.dataagent.service.nl2sql.Nl2SqlService;
import com.alibaba.cloud.ai.dataagent.service.sql.SqlSafetyPolicy;
import com.alibaba.cloud.ai.dataagent.util.*;
import com.alibaba.cloud.ai.dataagent.workflow.node.*;
import com.alibaba.cloud.ai.dataagent.workflow.dispatcher.*;
import com.alibaba.cloud.ai.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import reactor.core.publisher.Flux;
import static com.alibaba.cloud.ai.dataagent.constant.Constant.*;
import static com.alibaba.cloud.ai.graph.action.AsyncNodeAction.node_async;
import static com.alibaba.cloud.ai.graph.action.AsyncEdgeAction.edge_async;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

/** Real localhost TCP HTTP + production Controller/GraphService + SQL subgraph, not full application. */
class SqlSafetyHttpSseIntegrationTest {
    @org.springframework.context.annotation.Configuration
    @org.springframework.web.reactive.config.EnableWebFlux
    static class WebConfig {}

    @Test @Timeout(45)
    void allowedQueryReturnsJdbcResultOverHttpSse() throws Exception { run(true); }

    @Test @Timeout(45)
    void deniedQueryReturnsReasonAndCompleteOverHttpSse() throws Exception { run(false); }

    private void run(boolean allowed) throws Exception {
        boolean executionEntry = !allowed;        String url = "jdbc:h2:mem:safety_" + UUID.randomUUID() + ";DATABASE_TO_LOWER=true;MODE=MySQL";
        try (Connection keepAlive = DriverManager.getConnection(url, "sa", "")) {
            try (Statement s = keepAlive.createStatement()) {
                s.execute("CREATE SCHEMA product_db");
                s.execute("CREATE TABLE product_db.orders(id INT)");
                s.execute("INSERT INTO product_db.orders VALUES(1),(2)");
                s.execute("CREATE TABLE product_db.secrets(id INT)");
            }
            var model = mock(Nl2SqlService.class);
            var llm = mock(LlmService.class);
            var properties = mock(DataAgentProperties.class);
            when(properties.getMaxSqlRetryCount()).thenReturn(3);
            String sql = allowed ? "SELECT COUNT(*) AS total FROM product_db.ORDERS"
                    : "SELECT * FROM product_db.secrets";
            when(model.generateSql(any())).thenReturn(Flux.just(sql));
            when(model.sqlTrim(anyString())).thenAnswer(i -> i.getArgument(0));
            if (allowed) {
                when(model.performSemanticConsistency(any())).thenReturn(Flux.just(
                        ChatResponseUtil.createPureResponse("{\"passed\":true,\"reason\":\"test fixture\"}")));
            }
            var dsService = mock(AgentDatasourceService.class);
            Datasource datasource = new Datasource();
            datasource.setDatabaseName("product_db");
            datasource.setConnectionUrl(url);
            AgentDatasource association = new AgentDatasource();
            association.setDatasourceId(3);
            association.setDatasource(datasource);
            association.setSelectTables(List.of("orders"));
            when(dsService.getCurrentAgentDatasource(1L)).thenReturn(association);
            
            var datasourceService = mock(com.alibaba.cloud.ai.dataagent.service.datasource.DatasourceService.class);
            var accessorFactory = mock(com.alibaba.cloud.ai.dataagent.connector.accessor.AccessorFactory.class);
            var accessor = mock(Accessor.class);
            var config = new DbConfigBO();
            config.setSchema("product_db");
            config.setDialectType("h2");
            config.setUrl(url);
            AtomicInteger jdbcCalls = new AtomicInteger();
            if (allowed || executionEntry) {
                when(datasourceService.getDbConfig(any())).thenReturn(config);
                when(accessorFactory.getAccessorByDbConfig(any())).thenReturn(accessor);
                when(accessor.executeSqlAndReturnObject(any(), any())).thenAnswer(i -> {
                    jdbcCalls.incrementAndGet();
                    DbQueryParameter query = i.getArgument(1);
                    try (Connection connection = DriverManager.getConnection(url, "sa", "")) {
                        return SqlExecutor.executeSqlAndReturnObject(connection, query.getSchema(), query.getSql());
                    }
                });
            }
            var generate = new SqlGenerateNode(model, properties);
            var semantic = new SemanticConsistencyNode(model, dsService, new SqlSafetyPolicy());
            var execute = new SqlExecuteNode(dsService, datasourceService, accessorFactory, new SqlSafetyPolicy(), model, llm, properties);
            List<String> trace = new ArrayList<>();
            List<Integer> counts = new ArrayList<>();
            List<Boolean> decisions = new ArrayList<>();
            Map<String, Object> seed = new HashMap<>();
            var graph = new StateGraph(() -> {
                Map<String, KeyStrategy> keys = new HashMap<>();
                for (String key : List.of(SQL_GENERATE_OUTPUT, SQL_GENERATE_COUNT, SQL_REGENERATE_REASON,
                        SEMANTIC_CONSISTENCY_NODE_OUTPUT, SQL_EXECUTION_SAFETY_REJECTION, SQL_EXECUTE_NODE_OUTPUT, SQL_RESULT_LIST_MEMORY,
                        AGENT_ID, DB_DIALECT_TYPE, EVIDENCE, TABLE_RELATION_OUTPUT, QUERY_ENHANCE_NODE_OUTPUT,
                        PLANNER_NODE_OUTPUT, PLAN_CURRENT_STEP, IS_ONLY_NL2SQL)) {
                    keys.put(key, KeyStrategy.REPLACE);
                }
                return keys;
            });
            graph.addNode(SQL_GENERATE_NODE, node_async(state -> {
                trace.add(SQL_GENERATE_NODE);
                counts.add(state.value(SQL_GENERATE_COUNT, 0));
                return generate.apply(state);
            }));
            graph.addNode(SEMANTIC_CONSISTENCY_NODE, node_async(state -> {
                trace.add(SEMANTIC_CONSISTENCY_NODE);
                return semantic.apply(state);
            }));
            graph.addNode(SQL_EXECUTE_NODE, node_async(state -> {
                trace.add(SQL_EXECUTE_NODE);
                return execute.apply(state);
            }));
            graph.addNode(PLAN_EXECUTOR_NODE, node_async(state -> {
                trace.add(PLAN_EXECUTOR_NODE); // Deliberate test boundary, not the real planner.
                return Map.of();
            }));
            graph.addNode("http_test_fixture", node_async(state -> new HashMap<>(seed)));
            graph.addEdge(StateGraph.START, "http_test_fixture");
            graph.addEdge("http_test_fixture", executionEntry ? SQL_EXECUTE_NODE : SQL_GENERATE_NODE);
            graph.addConditionalEdges(SQL_GENERATE_NODE, edge_async(new SqlGenerateDispatcher(properties)),
                    Map.of(SQL_GENERATE_NODE, SQL_GENERATE_NODE, StateGraph.END, StateGraph.END,
                            SEMANTIC_CONSISTENCY_NODE, SEMANTIC_CONSISTENCY_NODE));
            var dispatcher = new SemanticConsistenceDispatcher();
            graph.addConditionalEdges(SEMANTIC_CONSISTENCY_NODE, edge_async(state -> {
                decisions.add(state.value(SEMANTIC_CONSISTENCY_NODE_OUTPUT, false));
                return dispatcher.apply(state);
            }), Map.of(SQL_GENERATE_NODE, SQL_GENERATE_NODE, SQL_EXECUTE_NODE, SQL_EXECUTE_NODE));
            graph.addConditionalEdges(SQL_EXECUTE_NODE, edge_async(new SQLExecutorDispatcher()),
                    Map.of(SQL_GENERATE_NODE, SQL_GENERATE_NODE, PLAN_EXECUTOR_NODE, PLAN_EXECUTOR_NODE, StateGraph.END, StateGraph.END));
            graph.addEdge(PLAN_EXECUTOR_NODE, StateGraph.END);
            seed.put(SQL_GENERATE_COUNT, 0);
            seed.put(DB_DIALECT_TYPE, "h2");
            seed.put(EVIDENCE, "");
            seed.put(TABLE_RELATION_OUTPUT, TestFixtures.createSchemaMap("product_db", "orders"));
            seed.put(QUERY_ENHANCE_NODE_OUTPUT, TestFixtures.createQueryEnhanceMap("订单表共有多少条记录？"));
            seed.put(PLANNER_NODE_OUTPUT, TestFixtures.createSingleSqlPlanJson());
            seed.put(PLAN_CURRENT_STEP, 1);
            if (!allowed) seed.put(SQL_GENERATE_OUTPUT, sql);
            var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
            var memory = mock(com.alibaba.cloud.ai.dataagent.service.graph.Context.MultiTurnContextManager.class);
            when(memory.buildContext(anyString())).thenReturn("");
            var service = new com.alibaba.cloud.ai.dataagent.service.graph.GraphServiceImpl(graph,
                    CompileConfig.builder().build(), mock(com.alibaba.cloud.ai.graph.checkpoint.BaseCheckpointSaver.class),
                    executor, memory, mock(com.alibaba.cloud.ai.dataagent.service.langfuse.LangfuseService.class),
                    mock(com.alibaba.cloud.ai.dataagent.service.langfuse.NodeTracingLifecycleListener.class));
            var context = new org.springframework.context.annotation.AnnotationConfigApplicationContext();
            reactor.netty.DisposableServer server = null;
            try {
                context.register(WebConfig.class);
                context.registerBean(com.alibaba.cloud.ai.dataagent.controller.GraphController.class,
                        () -> new com.alibaba.cloud.ai.dataagent.controller.GraphController(service));
                context.refresh();
                var adapter = new org.springframework.http.server.reactive.ReactorHttpHandlerAdapter(
                        org.springframework.web.server.adapter.WebHttpHandlerBuilder.applicationContext(context).build());
                server = reactor.netty.http.server.HttpServer.create().host("127.0.0.1").port(0)
                        .handle(adapter).bindNow();
                String endpoint = "http://127.0.0.1:" + server.port()
                        + "/api/stream/search?agentId=1&conversationId=http-test&nl2sqlOnly=true&query="
                        + java.net.URLEncoder.encode("订单表共有多少条记录？", java.nio.charset.StandardCharsets.UTF_8);
                var request = java.net.http.HttpRequest.newBuilder(java.net.URI.create(endpoint))
                        .timeout(java.time.Duration.ofSeconds(20)).header("Accept", "text/event-stream").GET().build();
                var response = java.net.http.HttpClient.newHttpClient().send(request,
                        java.net.http.HttpResponse.BodyHandlers.ofString(java.nio.charset.StandardCharsets.UTF_8));
                String wire = response.body();
                String scenario = allowed ? "allowed" : "denied";
                java.nio.file.Files.writeString(java.nio.file.Path.of("../docs/audit-logs/http-sse-" + scenario + ".txt"),
                        "HTTP " + response.statusCode() + "\n" + response.headers() + "\n\n" + wire);
                System.out.println("HTTP scenario=" + scenario + "; endpoint=" + endpoint + "; status=" + response.statusCode()
                        + "; nodes=" + trace + "; JDBC=" + jdbcCalls + "; body=" + wire);
                assertEquals(200, response.statusCode());
                assertTrue(response.headers().firstValue("Content-Type").orElse("").contains("text/event-stream"));
                var frames = wire.replace("\r\n", "\n").split("\n\n");
                int completions = 0, reasons = 0;
                StringBuilder resultPayload = new StringBuilder();
                for (String frame : frames) {
                    if (frame.isBlank()) continue;
                    if (frame.contains("event:complete")) completions++;
                    String json = frame.lines().filter(line -> line.startsWith("data:"))
                            .map(line -> line.substring(5)).collect(java.util.stream.Collectors.joining("\n"));
                    if (json.isBlank()) continue;
                    var data = JsonUtil.getObjectMapper().readTree(json);
                    if (data.path("complete").asBoolean()) continue;
                    assertFalse(data.path("error").asBoolean());
                    String text = data.path("text").asText("");
                    assertFalse(text.isEmpty(), "No empty display output");
                    if (text.contains("SQL 安全校验拒绝：")) reasons++;
                    if (data.path("textType").asText().equals("RESULT_SET")) resultPayload.append(text);
                }
                assertEquals(1, completions);
                assertFalse(wire.contains("event:error"));
                assertTrue(wire.stripTrailing().endsWith("}"));
                verifyNoInteractions(llm);
                if (allowed) {
                    assertEquals(1, jdbcCalls.get());
                    assertTrue(resultPayload.toString().contains("\"total\":\"2\""));
                    assertEquals(0, reasons);
                    assertEquals(List.of(SQL_GENERATE_NODE, SEMANTIC_CONSISTENCY_NODE, SQL_EXECUTE_NODE, PLAN_EXECUTOR_NODE), trace);
                }
                else {
                    assertEquals(1, reasons);
                    assertTrue(wire.contains("Table access denied"));
                    assertEquals(0, jdbcCalls.get());
                    assertEquals(List.of(SQL_EXECUTE_NODE), trace);
                    verifyNoInteractions(accessor, accessorFactory);
                    verify(model, never()).generateSql(any());
                    verify(model, never()).performSemanticConsistency(any());
                }
            }
            finally {
                if (server != null) server.disposeNow();
                context.close();
                executor.shutdownNow();
            }
        }
    }
}
