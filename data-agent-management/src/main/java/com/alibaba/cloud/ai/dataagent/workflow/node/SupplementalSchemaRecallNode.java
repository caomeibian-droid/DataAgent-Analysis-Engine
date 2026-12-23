/*
 * Copyright 2024-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0 (the "License");
 */
package com.alibaba.cloud.ai.dataagent.workflow.node;

import com.alibaba.cloud.ai.dataagent.dto.prompt.FeasibilityAssessmentOutputDTO;
import com.alibaba.cloud.ai.dataagent.entity.AgentDatasource;
import com.alibaba.cloud.ai.dataagent.service.datasource.AgentDatasourceService;
import com.alibaba.cloud.ai.dataagent.service.schema.SchemaService;
import com.alibaba.cloud.ai.dataagent.service.schema.SchemaGraphExpander;
import com.alibaba.cloud.ai.dataagent.util.ChatResponseUtil;
import com.alibaba.cloud.ai.dataagent.util.FluxUtil;
import com.alibaba.cloud.ai.dataagent.util.StateUtil;
import com.alibaba.cloud.ai.graph.GraphResponse;
import com.alibaba.cloud.ai.graph.OverAllState;
import com.alibaba.cloud.ai.graph.action.NodeAction;
import com.alibaba.cloud.ai.graph.streaming.StreamingOutput;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.ai.chat.model.ChatResponse;
import org.springframework.ai.document.Document;
import org.springframework.stereotype.Component;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Flux;

import static com.alibaba.cloud.ai.dataagent.constant.Constant.*;

/** Performs at most one focused, authorization-filtered schema vector recall. */
@Slf4j
@Component
@RequiredArgsConstructor
public class SupplementalSchemaRecallNode implements NodeAction {

	private final SchemaService schemaService;

	private final AgentDatasourceService agentDatasourceService;

	@org.springframework.beans.factory.annotation.Autowired(required = false)
	private com.alibaba.cloud.ai.dataagent.service.sql.AgentColumnPolicyService columnPolicyService;

	@Value("${spring.ai.alibaba.data-agent.vector-store.enable-schema-graph:false}")
	private boolean enableSchemaGraph;

	@Value("${spring.ai.alibaba.data-agent.vector-store.schema-graph-max-hops:5}")
	private int graphMaxHops = 5;

	@Value("${spring.ai.alibaba.data-agent.vector-store.schema-graph-max-paths:4}")
	private int graphMaxPaths = 4;

	@Value("${spring.ai.alibaba.data-agent.vector-store.schema-graph-max-explored:200}")
	private int graphMaxExplored = 200;

	@Value("${spring.ai.alibaba.data-agent.vector-store.schema-graph-max-added-tables:5}")
	private int graphMaxAddedTables = 5;

	@Value("${spring.ai.alibaba.data-agent.vector-store.schema-graph-max-estimated-characters:12000}")
	private int graphMaxEstimatedCharacters = 12000;

	@Override
	public Map<String, Object> apply(OverAllState state) {
		Map<String, Object> updates = recall(state);
		String message = String.valueOf(updates.getOrDefault(SCHEMA_SUPPLEMENT_ERROR, ""));
		Flux<ChatResponse> display = Flux.just(ChatResponseUtil.createResponse("正在根据缺失信息补充召回 Schema..."),
				ChatResponseUtil.createResponse(StringUtils.hasText(message) ? message : "补充 Schema 召回完成。"));
		Flux<GraphResponse<StreamingOutput>> generator = FluxUtil.createStreamingGeneratorWithMessages(this.getClass(),
				state, ignored -> updates, display);
		return Map.of(SCHEMA_SUPPLEMENT_RECALL_NODE, generator);
	}

	private Map<String, Object> recall(OverAllState state) {
		Map<String, Object> result = new HashMap<>();
		List<Document> existingTables = new ArrayList<>(
				StateUtil.getDocumentList(state, TABLE_DOCUMENTS_FOR_SCHEMA_OUTPUT));
		List<Document> existingColumns = new ArrayList<>(
				StateUtil.getDocumentList(state, COLUMN_DOCUMENTS__FOR_SCHEMA_OUTPUT));
		result.put(TABLE_DOCUMENTS_FOR_SCHEMA_OUTPUT, existingTables);
		result.put(COLUMN_DOCUMENTS__FOR_SCHEMA_OUTPUT, existingColumns);
		result.put(SCHEMA_SUPPLEMENT_COUNT, 1);
		result.put(SCHEMA_GRAPH_PATHS, "");

		int count = StateUtil.getObjectValue(state, SCHEMA_SUPPLEMENT_COUNT, Integer.class, 0);
		if (count >= 1) {
			return failure(result, "Schema 补充召回已执行过一次，当前查询已终止。");
		}
		try {
			String agentId = StateUtil.getStringValue(state, AGENT_ID);
			FeasibilityAssessmentOutputDTO assessment = StateUtil.getObjectValue(state,
					FEASIBILITY_ASSESSMENT_NODE_OUTPUT, FeasibilityAssessmentOutputDTO.class);
			String query = assessment == null ? null : assessment.getSupplementalQuery();
			if (!StringUtils.hasText(query)) {
				return failure(result, "联合评估未提供有效的补充检索词，当前查询已终止。");
			}

			AgentDatasource active = agentDatasourceService.getCurrentAgentDatasource(Long.valueOf(agentId));
			if (active == null || active.getDatasourceId() == null || active.getSelectTables() == null
					|| active.getSelectTables().isEmpty()) {
				return failure(result, "当前 Agent 缺少活动数据源或授权表配置，补充召回已拒绝。");
			}
			Set<String> allowed = active.getSelectTables().stream().map(SchemaRecallNode::normalizeTableName)
				.filter(name -> !name.isEmpty()).collect(Collectors.toSet());
			var columnScope = columnPolicyService == null
					? com.alibaba.cloud.ai.dataagent.service.sql.ColumnAccessScope.disabled()
					: columnPolicyService.scope(active);
			List<Document> recalled = new ArrayList<>(
					schemaService.getTableDocumentsByDatasource(active.getDatasourceId(), query));
			recalled.removeIf(doc -> !allowed.contains(tableName(doc)));
			recalled = new ArrayList<>(columnScope.filterTables(recalled));
			if (recalled.isEmpty()) {
				return failure(result, "补充召回未找到当前 Agent 有权访问的相关数据表，当前查询已终止。");
			}

			Map<String, Document> tablesByPhysicalName = new LinkedHashMap<>();
			for (Document document : columnScope.filterTables(existingTables)) {
				if (allowed.contains(tableName(document))) {
					tablesByPhysicalName.putIfAbsent(tableName(document), document);
				}
			}
			for (Document document : recalled) {
				tablesByPhysicalName.putIfAbsent(tableName(document), document);
			}
			List<Document> mergedTables = new ArrayList<>(tablesByPhysicalName.values());
			String graphSummary = "";
			if (enableSchemaGraph && mergedTables.size() >= 2) {
				try {
					List<Document> corpus = columnScope.filterTables(schemaService.getTableDocuments(active.getDatasourceId(), new ArrayList<>(allowed)));
					SchemaGraphExpander.Result expanded = SchemaGraphExpander.expand(corpus, mergedTables, allowed,
							new SchemaGraphExpander.Limits(graphMaxHops, graphMaxPaths, graphMaxExplored,
									graphMaxAddedTables, graphMaxEstimatedCharacters));
					if ("EXPANDED".equals(expanded.reason()) || "AMBIGUOUS_PATH".equals(expanded.reason())) {
						mergedTables = new ArrayList<>(expanded.tables());
					}
					graphSummary = expanded.reason() + ": " + expanded.paths();
				}
				catch (RuntimeException graphError) {
					log.warn("Supplemental Schema Graph expansion failed; keeping authorized merged candidates", graphError);
				}
			}
			List<String> mergedTableNames = mergedTables.stream().map(SupplementalSchemaRecallNode::tableName)
				.filter(name -> !name.isEmpty()).toList();
			List<Document> recalledColumns = columnScope.filterColumns(schemaService.getColumnDocumentsByTableName(active.getDatasourceId(),
					mergedTableNames));
			Map<String, Document> columnsByIdentity = new LinkedHashMap<>();
			for (Document document : columnScope.filterColumns(existingColumns)) {
				if (allowed.contains(columnTableName(document))) {
					columnsByIdentity.putIfAbsent(documentIdentity(document), document);
				}
			}
			for (Document document : recalledColumns) {
				if (allowed.contains(columnTableName(document))) {
					columnsByIdentity.putIfAbsent(documentIdentity(document), document);
				}
			}
			int estimatedCharacters = mergedTables.stream().mapToInt(doc -> doc.getText().length()).sum()
					+ columnsByIdentity.values().stream().mapToInt(doc -> doc.getText().length()).sum();
			if (enableSchemaGraph && estimatedCharacters > graphMaxEstimatedCharacters) {
				return failure(result, "补充后的 Schema 上下文超过图扩展预算，当前查询已终止。");
			}
			result.put(TABLE_DOCUMENTS_FOR_SCHEMA_OUTPUT, mergedTables);
			result.put(COLUMN_DOCUMENTS__FOR_SCHEMA_OUTPUT, new ArrayList<>(columnsByIdentity.values()));
			result.put(SCHEMA_GRAPH_PATHS, graphSummary);
			result.put(SCHEMA_SUPPLEMENT_ERROR, "");
			return result;
		}
		catch (Exception ex) {
			log.error("Focused schema recall failed", ex);
			return failure(result, "补充 Schema 向量召回失败，当前查询已终止，请稍后重试。");
		}
	}

	private Map<String, Object> failure(Map<String, Object> result, String message) {
		result.put(SCHEMA_SUPPLEMENT_ERROR, message);
		result.put(FINAL_ANSWER, message);
		return result;
	}

	private static String tableName(Document document) {
		return SchemaRecallNode.normalizeTableName(
				String.valueOf(document.getMetadata().getOrDefault("name", "")));
	}

	private static String columnTableName(Document document) {
		Object tableName = document.getMetadata().get("tableName");
		if (tableName == null) {
			tableName = document.getMetadata().get("table_name");
		}
		return SchemaRecallNode.normalizeTableName(tableName == null ? "" : tableName.toString());
	}

	private static String documentIdentity(Document document) {
		if (StringUtils.hasText(document.getId())) {
			return document.getId();
		}
		return columnTableName(document) + ":"
				+ String.valueOf(document.getMetadata().getOrDefault("name", document.getText()));
	}

}
