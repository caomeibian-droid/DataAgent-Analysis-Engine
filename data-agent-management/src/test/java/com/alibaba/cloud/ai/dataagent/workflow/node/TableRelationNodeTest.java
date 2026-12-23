/*
 * Copyright 2024-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0 (the "License");
 */
package com.alibaba.cloud.ai.dataagent.workflow.node;

import com.alibaba.cloud.ai.dataagent.bo.DbConfigBO;
import com.alibaba.cloud.ai.dataagent.common.TestFixtures;
import com.alibaba.cloud.ai.dataagent.dto.prompt.FeasibilityAssessmentOutputDTO;
import com.alibaba.cloud.ai.dataagent.dto.schema.SchemaDTO;
import com.alibaba.cloud.ai.dataagent.dto.schema.TableDTO;
import com.alibaba.cloud.ai.dataagent.entity.AgentDatasource;
import com.alibaba.cloud.ai.dataagent.service.datasource.AgentDatasourceService;
import com.alibaba.cloud.ai.dataagent.service.datasource.DatasourceService;
import com.alibaba.cloud.ai.dataagent.service.nl2sql.Nl2SqlService;
import com.alibaba.cloud.ai.dataagent.service.schema.SchemaService;
import com.alibaba.cloud.ai.dataagent.service.semantic.SemanticModelService;
import com.alibaba.cloud.ai.dataagent.support.GraphNodeTestSupport.NodeExecution;
import com.alibaba.cloud.ai.dataagent.util.ChatResponseUtil;
import com.alibaba.cloud.ai.dataagent.util.DatabaseUtil;
import com.alibaba.cloud.ai.graph.OverAllState;
import com.alibaba.cloud.ai.graph.state.strategy.ReplaceStrategy;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.ai.document.Document;
import reactor.core.publisher.Flux;

import static com.alibaba.cloud.ai.dataagent.constant.Constant.*;
import static com.alibaba.cloud.ai.dataagent.support.GraphNodeTestSupport.execute;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class TableRelationNodeTest {

	@Mock SchemaService schemaService;
	@Mock Nl2SqlService nl2SqlService;
	@Mock SemanticModelService semanticModelService;
	@Mock DatabaseUtil databaseUtil;
	@Mock DatasourceService datasourceService;
	@Mock AgentDatasourceService agentDatasourceService;
	private TableRelationNode node;

	@BeforeEach
	void setUp() {
		node = new TableRelationNode(schemaService, nl2SqlService, semanticModelService, databaseUtil, datasourceService,
				agentDatasourceService);
	}

	private OverAllState state(List<Document> tables) {
		OverAllState state = new OverAllState();
		for (String key : List.of(QUERY_ENHANCE_NODE_OUTPUT, EVIDENCE, MULTI_TURN_CONTEXT,
				TABLE_DOCUMENTS_FOR_SCHEMA_OUTPUT, COLUMN_DOCUMENTS__FOR_SCHEMA_OUTPUT, AGENT_ID, TABLE_RELATION_OUTPUT,
				DB_DIALECT_TYPE, TABLE_RELATION_RETRY_COUNT, TABLE_RELATION_EXCEPTION_OUTPUT,
				GENEGRATED_SEMANTIC_MODEL_PROMPT, FEASIBILITY_ASSESSMENT_NODE_OUTPUT, SCHEMA_SUPPLEMENT_QUERY)) {
			state.registerKeyAndStrategy(key, new ReplaceStrategy());
		}
		state.updateState(Map.of(QUERY_ENHANCE_NODE_OUTPUT, TestFixtures.createQueryEnhanceDTO("查询订单"), EVIDENCE,
				"订单业务知识", MULTI_TURN_CONTEXT, "上一轮查询用户", AGENT_ID, "1",
				TABLE_DOCUMENTS_FOR_SCHEMA_OUTPUT, tables, COLUMN_DOCUMENTS__FOR_SCHEMA_OUTPUT, List.of()));
		return state;
	}

	private Document table(String name) {
		return new Document(name, Map.of("name", name));
	}

	private void common(List<String> allowed) throws Exception {
		when(databaseUtil.getAgentDbConfig(1L))
			.thenReturn(DbConfigBO.builder().schema("product_db").dialectType("h2").build());
		AgentDatasource active = new AgentDatasource();
		active.setDatasourceId(10);
		active.setSelectTables(allowed);
		when(agentDatasourceService.getCurrentAgentDatasource(1L)).thenReturn(active);
		when(datasourceService.getLogicalRelations(10)).thenReturn(Collections.emptyList());
		when(semanticModelService.getByAgentIdAndTableNames(eq(1L), anyList())).thenReturn(List.of());
		doAnswer(invocation -> {
			List<Document> docs = invocation.getArgument(2);
			SchemaDTO schema = invocation.getArgument(3);
			List<TableDTO> result = new ArrayList<>();
			for (Document document : docs) {
				TableDTO table = new TableDTO();
				table.setName(String.valueOf(document.getMetadata().get("name")));
				result.add(table);
			}
			schema.setTable(result);
			schema.setForeignKeys(new ArrayList<>());
			return null;
		}).when(schemaService).buildSchemaFromDocuments(anyString(), anyList(), anyList(), any(SchemaDTO.class));
	}

	private void assessment(FeasibilityAssessmentOutputDTO.RequirementType type, List<String> selected,
			String supplementalQuery) {
		when(nl2SqlService.assessSchema(any(SchemaDTO.class), anyString(), anyString(), anyString(), any()))
			.thenAnswer(invocation -> {
				FeasibilityAssessmentOutputDTO result = new FeasibilityAssessmentOutputDTO();
				result.setRequirementType(type);
				result.setLanguage("zh-CN");
				result.setContent(type == FeasibilityAssessmentOutputDTO.RequirementType.DATA_ANALYSIS ? "查询订单"
						: "缺少订单明细");
				result.setSelectedTables(selected);
				result.setSupplementalQuery(supplementalQuery);
				Consumer<FeasibilityAssessmentOutputDTO> consumer = invocation.getArgument(4);
				consumer.accept(result);
				return Flux.just(ChatResponseUtil.createPureResponse("combined assessment"));
			});
	}

	@Test
	void normalPathUsesOneCombinedAssessmentAndProducesSelectedSchema() throws Exception {
		common(List.of("orders", "users"));
		assessment(FeasibilityAssessmentOutputDTO.RequirementType.DATA_ANALYSIS, List.of("orders"), null);
		NodeExecution execution = execute(node.apply(state(List.of(table("orders"), table("users")))),
				TABLE_RELATION_OUTPUT);
		SchemaDTO selected = (SchemaDTO) execution.finalResult().get(TABLE_RELATION_OUTPUT);
		assertEquals(List.of("orders"), selected.getTable().stream().map(TableDTO::getName).toList());
		assertEquals(FeasibilityAssessmentOutputDTO.RequirementType.DATA_ANALYSIS,
				((FeasibilityAssessmentOutputDTO) execution.finalResult().get(FEASIBILITY_ASSESSMENT_NODE_OUTPUT))
					.getRequirementType());
		verify(nl2SqlService, times(1)).assessSchema(any(), anyString(), anyString(), anyString(), any());
		verify(nl2SqlService, never()).fineSelect(any(), anyString(), anyString(), any(), any(), any());
	}

	@Test
	void unauthorizedCandidateIsNotSentToCombinedLlm() throws Exception {
		common(List.of("orders"));
		assessment(FeasibilityAssessmentOutputDTO.RequirementType.DATA_ANALYSIS, List.of("orders"), null);
		execute(node.apply(state(List.of(table("orders"), table("secret_audit")))), TABLE_RELATION_OUTPUT);
		ArgumentCaptor<SchemaDTO> candidate = ArgumentCaptor.forClass(SchemaDTO.class);
		verify(nl2SqlService).assessSchema(candidate.capture(), anyString(), anyString(), anyString(), any());
		assertEquals(List.of("orders"), candidate.getValue().getTable().stream().map(TableDTO::getName).toList());
	}

	@Test
	void schemaGapPublishesFocusedSupplementQuery() throws Exception {
		common(List.of("orders", "order_items"));
		assessment(FeasibilityAssessmentOutputDTO.RequirementType.SCHEMA_INSUFFICIENT, List.of("orders"),
				"订单明细 商品关联");
		NodeExecution execution = execute(node.apply(state(List.of(table("orders")))), TABLE_RELATION_OUTPUT);
		assertEquals("订单明细 商品关联", execution.finalResult().get(SCHEMA_SUPPLEMENT_QUERY));
	}

	@Test
	void missingAuthorizationIsRejectedBeforeLlm() throws Exception {
		when(databaseUtil.getAgentDbConfig(1L))
			.thenReturn(DbConfigBO.builder().schema("product_db").dialectType("h2").build());
		AgentDatasource active = new AgentDatasource();
		active.setDatasourceId(10);
		active.setSelectTables(List.of());
		when(agentDatasourceService.getCurrentAgentDatasource(1L)).thenReturn(active);
		assertThrows(IllegalStateException.class, () -> node.apply(state(List.of(table("orders")))));
		verifyNoInteractions(nl2SqlService);
	}

}
