/*
 * Copyright 2024-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0 (the "License");
 */
package com.alibaba.cloud.ai.dataagent.workflow.node;

import com.alibaba.cloud.ai.dataagent.dto.prompt.FeasibilityAssessmentOutputDTO;
import com.alibaba.cloud.ai.dataagent.entity.AgentDatasource;
import com.alibaba.cloud.ai.dataagent.service.datasource.AgentDatasourceService;
import com.alibaba.cloud.ai.dataagent.service.schema.SchemaService;
import com.alibaba.cloud.ai.dataagent.support.GraphNodeTestSupport.NodeExecution;
import com.alibaba.cloud.ai.graph.OverAllState;
import com.alibaba.cloud.ai.graph.state.strategy.ReplaceStrategy;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.ai.document.Document;
import org.springframework.test.util.ReflectionTestUtils;

import static com.alibaba.cloud.ai.dataagent.constant.Constant.*;
import static com.alibaba.cloud.ai.dataagent.support.GraphNodeTestSupport.execute;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class SupplementalSchemaRecallNodeTest {

	@Mock SchemaService schemaService;
	@Mock AgentDatasourceService agentDatasourceService;
	private SupplementalSchemaRecallNode node;

	@BeforeEach
	void setUp() {
		node = new SupplementalSchemaRecallNode(schemaService, agentDatasourceService);
	}

	private OverAllState state(int count, List<Document> tables) {
		OverAllState state = new OverAllState();
		for (String key : List.of(AGENT_ID, FEASIBILITY_ASSESSMENT_NODE_OUTPUT, SCHEMA_SUPPLEMENT_COUNT,
				SCHEMA_SUPPLEMENT_ERROR, TABLE_DOCUMENTS_FOR_SCHEMA_OUTPUT, COLUMN_DOCUMENTS__FOR_SCHEMA_OUTPUT,
				FINAL_ANSWER, SCHEMA_GRAPH_PATHS)) {
			state.registerKeyAndStrategy(key, new ReplaceStrategy());
		}
		FeasibilityAssessmentOutputDTO assessment = new FeasibilityAssessmentOutputDTO();
		assessment.setRequirementType(FeasibilityAssessmentOutputDTO.RequirementType.SCHEMA_INSUFFICIENT);
		assessment.setSupplementalQuery("订单明细 商品关联");
		state.updateState(Map.of(AGENT_ID, "1", FEASIBILITY_ASSESSMENT_NODE_OUTPUT, assessment,
				SCHEMA_SUPPLEMENT_COUNT, count, TABLE_DOCUMENTS_FOR_SCHEMA_OUTPUT, tables,
				COLUMN_DOCUMENTS__FOR_SCHEMA_OUTPUT, List.of()));
		return state;
	}

	private Document table(String name) {
		return new Document(name, Map.of("name", name));
	}

	private Document table(String name, String foreignKey) {
		return new Document(name, Map.of("name", name, "foreignKey", foreignKey));
	}

	private AgentDatasource active(String... tables) {
		AgentDatasource active = new AgentDatasource();
		active.setDatasourceId(10);
		active.setSelectTables(List.of(tables));
		return active;
	}

	@Test
	void mergesByPhysicalTableNameAndIncrementsCount() throws Exception {
		when(agentDatasourceService.getCurrentAgentDatasource(1L)).thenReturn(active("orders", "order_items"));
		when(schemaService.getTableDocumentsByDatasource(10, "订单明细 商品关联"))
			.thenReturn(List.of(table("ORDERS"), table("order_items")));
		when(schemaService.getColumnDocumentsByTableName(eq(10), anyList())).thenReturn(List.of());
		NodeExecution execution = execute(node.apply(state(0, List.of(table("orders")))),
				SCHEMA_SUPPLEMENT_RECALL_NODE);
		List<?> merged = (List<?>) execution.finalResult().get(TABLE_DOCUMENTS_FOR_SCHEMA_OUTPUT);
		assertEquals(2, merged.size());
		assertEquals(1, execution.finalResult().get(SCHEMA_SUPPLEMENT_COUNT));
		assertEquals("", execution.finalResult().get(SCHEMA_SUPPLEMENT_ERROR));
	}

	@Test
	void unauthorizedRecallIsRejected() throws Exception {
		when(agentDatasourceService.getCurrentAgentDatasource(1L)).thenReturn(active("orders"));
		when(schemaService.getTableDocumentsByDatasource(anyInt(), anyString()))
			.thenReturn(List.of(table("secret_audit")));
		NodeExecution execution = execute(node.apply(state(0, List.of(table("orders")))),
				SCHEMA_SUPPLEMENT_RECALL_NODE);
		assertTrue(String.valueOf(execution.finalResult().get(SCHEMA_SUPPLEMENT_ERROR)).contains("有权访问"));
		assertTrue(execution.finalResult().containsKey(FINAL_ANSWER));
		verify(schemaService, never()).getColumnDocumentsByTableName(anyInt(), anyList());
	}

	@Test
	void vectorFailureEndsExplicitly() throws Exception {
		when(agentDatasourceService.getCurrentAgentDatasource(1L)).thenReturn(active("orders"));
		when(schemaService.getTableDocumentsByDatasource(anyInt(), anyString()))
			.thenThrow(new RuntimeException("vector down"));
		NodeExecution execution = execute(node.apply(state(0, List.of(table("orders")))),
				SCHEMA_SUPPLEMENT_RECALL_NODE);
		assertTrue(String.valueOf(execution.finalResult().get(FINAL_ANSWER)).contains("向量召回失败"));
		assertEquals(1, execution.finalResult().get(SCHEMA_SUPPLEMENT_COUNT));
	}

	@Test
	void checkpointedCountPreventsSecondRecall() throws Exception {
		NodeExecution execution = execute(node.apply(state(1, List.of(table("orders")))),
				SCHEMA_SUPPLEMENT_RECALL_NODE);
		assertTrue(String.valueOf(execution.finalResult().get(FINAL_ANSWER)).contains("已执行过一次"));
		verifyNoInteractions(schemaService, agentDatasourceService);
	}

	@Test
	void newCandidateTriggersAuthorizedGraphReExpansion() throws Exception {
		ReflectionTestUtils.setField(node, "enableSchemaGraph", true);
		when(agentDatasourceService.getCurrentAgentDatasource(1L))
			.thenReturn(active("users", "orders", "order_items", "skus", "products"));
		when(schemaService.getTableDocumentsByDatasource(10, "订单明细 商品关联"))
			.thenReturn(List.of(table("products")));
		when(schemaService.getTableDocuments(eq(10), anyList())).thenReturn(List.of(
			table("users"), table("orders", "orders.user_id=users.id"),
			table("order_items", "order_items.order_id=orders.id"),
			table("skus", "skus.id=order_items.sku_id、skus.product_id=products.id"), table("products")));
		when(schemaService.getColumnDocumentsByTableName(eq(10), anyList())).thenReturn(List.of());
		NodeExecution execution = execute(node.apply(state(0, List.of(table("users")))),
				SCHEMA_SUPPLEMENT_RECALL_NODE);
		List<Document> merged = (List<Document>) execution.finalResult().get(TABLE_DOCUMENTS_FOR_SCHEMA_OUTPUT);
		assertEquals(List.of("users", "products", "orders", "order_items", "skus"),
			merged.stream().map(doc -> doc.getMetadata().get("name")).toList());
		assertTrue(String.valueOf(execution.finalResult().get(SCHEMA_GRAPH_PATHS)).contains("order_items"));
	}

}
