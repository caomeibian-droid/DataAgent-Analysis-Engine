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
package com.alibaba.cloud.ai.dataagent.workflow.node;

import com.alibaba.cloud.ai.dataagent.dto.prompt.QueryEnhanceOutputDTO;
import com.alibaba.cloud.ai.dataagent.entity.AgentDatasource;
import com.alibaba.cloud.ai.dataagent.service.datasource.AgentDatasourceService;
import com.alibaba.cloud.ai.graph.GraphResponse;
import com.alibaba.cloud.ai.graph.OverAllState;
import com.alibaba.cloud.ai.graph.action.NodeAction;
import com.alibaba.cloud.ai.graph.streaming.StreamingOutput;
import com.alibaba.cloud.ai.dataagent.service.schema.SchemaService;
import com.alibaba.cloud.ai.dataagent.service.schema.AuthorizedSchemaRetrieval;
import com.alibaba.cloud.ai.dataagent.service.schema.SchemaGraphExpander;
import com.alibaba.cloud.ai.dataagent.util.ChatResponseUtil;
import com.alibaba.cloud.ai.dataagent.util.FluxUtil;
import com.alibaba.cloud.ai.dataagent.util.StateUtil;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import lombok.extern.slf4j.Slf4j;
import org.springframework.ai.chat.model.ChatResponse;
import org.springframework.ai.document.Document;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.Map;

import static com.alibaba.cloud.ai.dataagent.constant.Constant.*;

/**
 * Schema recall node that retrieves relevant database schema information based on
 * keywords and intent.
 *
 * This node is responsible for: - Recalling relevant tables based on user input -
 * Retrieving column documents based on extracted keywords - Organizing schema information
 * for subsequent processing - Providing streaming feedback during recall process
 *
 * @author zhangshenghang
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SchemaRecallNode implements NodeAction {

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
	public Map<String, Object> apply(OverAllState state) throws Exception {

		// get input information
		QueryEnhanceOutputDTO queryEnhanceOutputDTO = StateUtil.getObjectValue(state, QUERY_ENHANCE_NODE_OUTPUT,
				QueryEnhanceOutputDTO.class);
		String input = queryEnhanceOutputDTO.getCanonicalQuery();
		String agentId = StateUtil.getStringValue(state, AGENT_ID);

		// 查询 Agent 的激活数据源
		AgentDatasource activeDatasource;
		try {
			activeDatasource = agentDatasourceService.getCurrentAgentDatasource(Long.valueOf(agentId));
		}
		catch (Exception ex) {
			activeDatasource = null;
		}
		Integer datasourceId = activeDatasource == null ? null : activeDatasource.getDatasourceId();
		Set<String> allowedTables = activeDatasource == null || activeDatasource.getSelectTables() == null
				? Collections.emptySet() : activeDatasource.getSelectTables().stream().map(SchemaRecallNode::normalizeTableName)
					.filter(name -> !name.isEmpty()).collect(Collectors.toSet());

		if (datasourceId == null || allowedTables.isEmpty()) {
			log.warn("Agent {} has no active datasource", agentId);
			// 返回空结果
			String noDataSourceMessage = """
					\n 该智能体没有激活的数据源

					这可能是因为：
					1. 数据源尚未配置或关联。
					2. 所有数据源都已被禁用。
					3. 请先配置并激活数据源。
					流程已终止。
					""";

			Flux<ChatResponse> displayFlux = Flux.create(emitter -> {
				emitter.next(ChatResponseUtil.createResponse(noDataSourceMessage));
				emitter.complete();
			});

			Flux<GraphResponse<StreamingOutput>> generator = FluxUtil
				.createStreamingGeneratorWithMessages(this.getClass(), state, currentState -> {
					return Map.of(TABLE_DOCUMENTS_FOR_SCHEMA_OUTPUT, Collections.emptyList(),
							COLUMN_DOCUMENTS__FOR_SCHEMA_OUTPUT, Collections.emptyList(), SCHEMA_SUPPLEMENT_COUNT, 0,
							SCHEMA_SUPPLEMENT_ERROR, "Agent has no authorized table configuration");
				}, displayFlux);

			return Map.of(SCHEMA_RECALL_NODE_OUTPUT, generator);
		}
		var columnScope = columnPolicyService == null
				? com.alibaba.cloud.ai.dataagent.service.sql.ColumnAccessScope.disabled()
				: columnPolicyService.scope(activeDatasource);

		// Execute business logic first - recall schema information immediately
		List<Document> recalledDocuments = schemaService instanceof AuthorizedSchemaRetrieval authorizedRetrieval
				? authorizedRetrieval.getAuthorizedTableDocuments(datasourceId, input, new ArrayList<>(allowedTables))
				: schemaService.getTableDocumentsByDatasource(datasourceId, input);
		List<Document> tableDocuments = new ArrayList<>(recalledDocuments);
		tableDocuments.removeIf(document -> !allowedTables
			.contains(normalizeTableName(String.valueOf(document.getMetadata().getOrDefault("name", "")))));
		tableDocuments = new ArrayList<>(columnScope.filterTables(tableDocuments));
		List<Document> originalTableDocuments = List.copyOf(tableDocuments);
		String graphPathSummary = "";
		if (enableSchemaGraph && tableDocuments.size() >= 2) {
			List<String> initialNames = extractTableName(tableDocuments);
			try {
				List<Document> authorizedCorpus = columnScope.filterTables(schemaService.getTableDocuments(datasourceId,
						new ArrayList<>(allowedTables)));
				SchemaGraphExpander.Result expanded = SchemaGraphExpander.expand(authorizedCorpus, tableDocuments,
						allowedTables, new SchemaGraphExpander.Limits(graphMaxHops, graphMaxPaths, graphMaxExplored,
								graphMaxAddedTables, graphMaxEstimatedCharacters));
				if ("EXPANDED".equals(expanded.reason()) || "AMBIGUOUS_PATH".equals(expanded.reason())) {
					tableDocuments = new ArrayList<>(expanded.tables());
				}
				graphPathSummary = expanded.reason() + ": " + expanded.paths();
				log.info("Schema Graph datasource={} before={} after={} reason={} paths={}", datasourceId,
						initialNames, extractTableName(tableDocuments), expanded.reason(), expanded.paths());
			}
			catch (RuntimeException error) {
				log.warn("Schema Graph expansion failed; retaining vector candidates for datasource={}", datasourceId, error);
			}
		}
		// extract table names
		List<String> recalledTableNames = extractTableName(tableDocuments);
		List<Document> columnDocuments = schemaService.getColumnDocumentsByTableName(datasourceId, recalledTableNames);
		columnDocuments = columnScope.filterColumns(columnDocuments);
		if (enableSchemaGraph && tableDocuments.size() > originalTableDocuments.size()) {
			int estimatedCharacters = tableDocuments.stream().mapToInt(doc -> doc.getText().length()).sum()
					+ columnDocuments.stream().mapToInt(doc -> doc.getText().length()).sum();
			if (estimatedCharacters > graphMaxEstimatedCharacters) {
				log.warn("Schema Graph context budget exceeded for datasource={}, estimatedCharacters={}", datasourceId,
						estimatedCharacters);
				tableDocuments = new ArrayList<>(originalTableDocuments);
				graphPathSummary = "BUDGET_EXCEEDED: expanded Schema context was discarded";
				recalledTableNames = extractTableName(tableDocuments);
				columnDocuments = schemaService.getColumnDocumentsByTableName(datasourceId, recalledTableNames);
				columnDocuments = columnScope.filterColumns(columnDocuments);
			}
		}
		List<Document> finalTableDocuments = tableDocuments;
		List<String> finalRecalledTableNames = recalledTableNames;
		List<Document> finalColumnDocuments = columnDocuments;
		String finalGraphPathSummary = graphPathSummary;

		String failMessage = """
				\n 未检索到相关数据表

				这可能是因为：
				1. 数据源尚未初始化。
				2. 您的提问与当前数据库中的表结构无关。
				3. 请尝试点击“初始化数据源”或换一个与业务相关的问题。
				4. 如果你用A嵌入模型初始化数据源，却更换为B嵌入模型，请重新初始化数据源
				流程已终止。
				""";

		Flux<ChatResponse> displayFlux = Flux.create(emitter -> {
			emitter.next(ChatResponseUtil.createResponse("开始初步召回Schema信息..."));
			emitter.next(ChatResponseUtil.createResponse(
					"初步表信息召回完成，数量: " + finalTableDocuments.size() + "，表名: " + String.join(", ", finalRecalledTableNames)));
			if (finalTableDocuments.isEmpty()) {
				emitter.next(ChatResponseUtil.createResponse(failMessage));
			}
			emitter.next(ChatResponseUtil.createResponse("初步Schema信息召回完成."));
			emitter.complete();
		});

		Flux<GraphResponse<StreamingOutput>> generator = FluxUtil.createStreamingGeneratorWithMessages(this.getClass(),
				state, currentState -> {
					return Map.of(TABLE_DOCUMENTS_FOR_SCHEMA_OUTPUT, finalTableDocuments,
							COLUMN_DOCUMENTS__FOR_SCHEMA_OUTPUT, finalColumnDocuments, SCHEMA_SUPPLEMENT_COUNT, 0,
							SCHEMA_SUPPLEMENT_ERROR, "", SCHEMA_GRAPH_PATHS, finalGraphPathSummary);
				}, displayFlux);

		// Return the processing result
		return Map.of(SCHEMA_RECALL_NODE_OUTPUT, generator);
	}

	static String normalizeTableName(String tableName) {
		if (tableName == null) {
			return "";
		}
		String normalized = tableName.trim().replace("`", "").replace("\"", "");
		int separator = normalized.lastIndexOf('.');
		if (separator >= 0) {
			normalized = normalized.substring(separator + 1);
		}
		return normalized.toLowerCase(Locale.ROOT);
	}

	private static List<String> extractTableName(List<Document> tableDocuments) {
		List<String> tableNames = new ArrayList<>();
		// metadata中的name字段
		for (Document document : tableDocuments) {
			String name = (String) document.getMetadata().get("name");
			if (name != null && !name.isEmpty()) {
				tableNames.add(name);
			}
		}
		log.info("At this SchemaRecallNode, Recall tables are: {}", tableNames);
		return tableNames;

	}

}
