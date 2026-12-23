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

/** Real compiled SQL subgraph; fake model/config boundaries, real H2 and SqlExecutor. */
class SqlSafetyGraphIntegrationTest {
    @Test @Timeout(30)
    void deniedSqlRetriesToLimitWithoutSemanticModelOrExecution() throws Exception {
        runScenario(false);
    }

    @Test @Timeout(30)
    void allowedSqlReachesRealJdbcAndPlanBoundary() throws Exception {
        runScenario(true);
    }

    @Test @Timeout(30)
    void executionGuardRejectsUnauthorizedSqlAndEndsWithMessage() throws Exception {
        runScenario(false, true, 0);
    }

    @Test @Timeout(30)
    void executionGuardRejectsMissingAgentDatasourceAndWhitelist() throws Exception {
        for (int missing = 1; missing <= 4; missing++) {
            runScenario(true, true, missing);
        }
    }

    private void runScenario(boolean allowed) throws Exception {
        runScenario(allowed, false, 0);
    }

    private void runScenario(boolean allowed, boolean executionEntry, int missing) throws Exception {
        String url = "jdbc:h2:mem:safety_" + UUID.randomUUID() + ";DATABASE_TO_LOWER=true;MODE=MySQL";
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
            graph.addEdge(StateGraph.START, executionEntry ? SQL_EXECUTE_NODE : SQL_GENERATE_NODE);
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
            var compiled = graph.compile();
            compiled.setMaxIterations(30);
            Map<String, Object> input = new HashMap<>();
            input.put(SQL_GENERATE_COUNT, 0);
            input.put(AGENT_ID, "1");
            input.put(DB_DIALECT_TYPE, "h2");
            input.put(EVIDENCE, "");
            input.put(TABLE_RELATION_OUTPUT, TestFixtures.createSchemaMap("product_db", "orders"));
            input.put(QUERY_ENHANCE_NODE_OUTPUT, TestFixtures.createQueryEnhanceMap("订单表共有多少条记录？"));
            input.put(PLANNER_NODE_OUTPUT, TestFixtures.createSingleSqlPlanJson());
            input.put(PLAN_CURRENT_STEP, 1);
            input.put(IS_ONLY_NL2SQL, true);
            if (executionEntry) {
                input.put(SQL_GENERATE_OUTPUT, sql);
                if (missing == 1) input.remove(AGENT_ID);
                if (missing == 2) when(dsService.getCurrentAgentDatasource(1L)).thenReturn(null);
                if (missing == 3) association.setSelectTables(List.of());
                if (missing == 4) when(model.sqlTrim(anyString())).thenReturn("SELECT * FROM product_db.secrets");
            }
            var outputs = compiled.stream(input).collectList().block(java.time.Duration.ofSeconds(20));
            assertNotNull(outputs);
            var result = outputs.get(outputs.size() - 1).state();
            if (executionEntry) {
                assertEquals(List.of(SQL_EXECUTE_NODE), trace);
                String reason = result.value(SQL_EXECUTION_SAFETY_REJECTION, "");
                assertFalse(reason.isBlank());
                if (missing == 0 || missing == 4) assertTrue(reason.contains("Table access denied"));
                String text = outputs.stream()
                        .filter(o -> o instanceof com.alibaba.cloud.ai.graph.streaming.StreamingOutput)
                        .map(o -> ((com.alibaba.cloud.ai.graph.streaming.StreamingOutput<?>) o).chunk())
                        .collect(java.util.stream.Collectors.joining());
                assertTrue(text.contains("SQL 安全校验拒绝："));
                assertTrue(text.contains(reason));
                assertEquals(1, result.value(PLAN_CURRENT_STEP).orElseThrow());
                assertEquals(0, result.value(SQL_GENERATE_COUNT).orElseThrow());
                var retry = (com.alibaba.cloud.ai.dataagent.dto.datasource.SqlRetryDto)
                        result.value(SQL_REGENERATE_REASON).orElseThrow();
                assertFalse(retry.sqlExecuteFail());
                assertFalse(retry.semanticFail());
                verify(model, never()).generateSql(any());
                verify(model, never()).performSemanticConsistency(any());
                verifyNoInteractions(llm, accessor, accessorFactory);
                assertEquals(0, jdbcCalls.get());
                System.out.println("execution guard END; missing=" + missing + "; nodes=" + trace + "; reason=" + reason + "; stream=" + text);
                return;
            }
            System.out.println("allowed=" + allowed + " nodes=" + trace + " counts=" + counts
                    + " decisions=" + decisions + " JDBC=" + jdbcCalls + " final=" + result.data());
            verifyNoInteractions(llm);
            if (allowed) {
                assertEquals(List.of(SQL_GENERATE_NODE, SEMANTIC_CONSISTENCY_NODE, SQL_EXECUTE_NODE,
                        PLAN_EXECUTOR_NODE), trace);
                assertEquals(List.of(true), decisions);
                assertEquals(1, jdbcCalls.get());
                assertEquals(2, result.value(PLAN_CURRENT_STEP).orElseThrow());
                assertEquals(List.of(Map.of("total", "2")), result.value(SQL_RESULT_LIST_MEMORY).orElseThrow());
                verify(model).performSemanticConsistency(any());
                verify(model).generateSql(any());
                verify(dsService, times(2)).getCurrentAgentDatasource(1L);
                verify(datasourceService).getDbConfig(datasource);
                verify(accessorFactory).getAccessorByDbConfig(config);
            }
            else {
                assertEquals(List.of(SQL_GENERATE_NODE, SEMANTIC_CONSISTENCY_NODE, SQL_GENERATE_NODE,
                        SEMANTIC_CONSISTENCY_NODE, SQL_GENERATE_NODE, SEMANTIC_CONSISTENCY_NODE,
                        SQL_GENERATE_NODE), trace);
                assertEquals(List.of(0, 1, 2, 3), counts);
                assertEquals(List.of(false, false, false), decisions);
                var requests = org.mockito.ArgumentCaptor.forClass(
                        com.alibaba.cloud.ai.dataagent.dto.prompt.SqlGenerationDTO.class);
                verify(model, times(3)).generateSql(requests.capture());
                for (var retry : requests.getAllValues().subList(1, 3)) {
                    assertEquals(sql, retry.getSql());
                    assertTrue(retry.getExceptionMessage().contains("Table access denied"));
                }
                var reason = (com.alibaba.cloud.ai.dataagent.dto.datasource.SqlRetryDto)
                        result.value(SQL_REGENERATE_REASON).orElseThrow();
                assertTrue(reason.semanticFail());
                verify(model, never()).performSemanticConsistency(any());
                verifyNoInteractions(datasourceService, accessorFactory, accessor);
                assertEquals(0, jdbcCalls.get());
                assertEquals(StateGraph.END, result.value(SQL_GENERATE_OUTPUT).orElseThrow());
                assertEquals(0, result.value(SQL_GENERATE_COUNT).orElseThrow());
                assertEquals(1, result.value(PLAN_CURRENT_STEP).orElseThrow());
            }
        }
    }
}
