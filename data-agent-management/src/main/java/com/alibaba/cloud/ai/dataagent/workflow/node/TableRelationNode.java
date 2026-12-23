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

import static com.alibaba.cloud.ai.dataagent.constant.Constant.AGENT_ID;
import static com.alibaba.cloud.ai.dataagent.constant.Constant.COLUMN_DOCUMENTS__FOR_SCHEMA_OUTPUT;
import static com.alibaba.cloud.ai.dataagent.constant.Constant.DB_DIALECT_TYPE;
import static com.alibaba.cloud.ai.dataagent.constant.Constant.EVIDENCE;
import static com.alibaba.cloud.ai.dataagent.constant.Constant.FEASIBILITY_ASSESSMENT_NODE_OUTPUT;
import static com.alibaba.cloud.ai.dataagent.constant.Constant.GENEGRATED_SEMANTIC_MODEL_PROMPT;
import static com.alibaba.cloud.ai.dataagent.constant.Constant.MULTI_TURN_CONTEXT;
import static com.alibaba.cloud.ai.dataagent.constant.Constant.SCHEMA_SUPPLEMENT_QUERY;
import static com.alibaba.cloud.ai.dataagent.constant.Constant.SCHEMA_GRAPH_PATHS;
import static com.alibaba.cloud.ai.dataagent.constant.Constant.TABLE_DOCUMENTS_FOR_SCHEMA_OUTPUT;
import static com.alibaba.cloud.ai.dataagent.constant.Constant.TABLE_RELATION_EXCEPTION_OUTPUT;
import static com.alibaba.cloud.ai.dataagent.constant.Constant.TABLE_RELATION_OUTPUT;
import static com.alibaba.cloud.ai.dataagent.constant.Constant.TABLE_RELATION_RETRY_COUNT;
import static com.alibaba.cloud.ai.dataagent.prompt.PromptHelper.buildSemanticModelPrompt;

import com.alibaba.cloud.ai.dataagent.bo.DbConfigBO;
import com.alibaba.cloud.ai.dataagent.dto.schema.SchemaDTO;
import com.alibaba.cloud.ai.dataagent.dto.schema.TableDTO;
import com.alibaba.cloud.ai.dataagent.dto.prompt.FeasibilityAssessmentOutputDTO;
import com.alibaba.cloud.ai.dataagent.entity.AgentDatasource;
import com.alibaba.cloud.ai.dataagent.entity.LogicalRelation;
import com.alibaba.cloud.ai.dataagent.entity.SemanticModel;
import com.alibaba.cloud.ai.dataagent.service.datasource.AgentDatasourceService;
import com.alibaba.cloud.ai.dataagent.service.datasource.DatasourceService;
import com.alibaba.cloud.ai.dataagent.service.nl2sql.Nl2SqlService;
import com.alibaba.cloud.ai.dataagent.service.schema.SchemaService;
import com.alibaba.cloud.ai.dataagent.service.semantic.SemanticModelService;
import com.alibaba.cloud.ai.dataagent.util.ChatResponseUtil;
import com.alibaba.cloud.ai.dataagent.util.DatabaseUtil;
import com.alibaba.cloud.ai.dataagent.util.FluxUtil;
import com.alibaba.cloud.ai.dataagent.util.StateUtil;
import com.alibaba.cloud.ai.graph.GraphResponse;
import com.alibaba.cloud.ai.graph.OverAllState;
import com.alibaba.cloud.ai.graph.action.NodeAction;
import com.alibaba.cloud.ai.graph.streaming.StreamingOutput;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.HashSet;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.springframework.ai.chat.model.ChatResponse;
import org.springframework.ai.document.Document;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;

/**
 * Table relationship inference node that automatically completes complex structures like
 * JOINs and foreign keys.
 *
 * <p>
 * This node is responsible for: - Inferring relationships between tables and fields -
 * Building initial schema from documents - Processing schema selection based on input and
 * evidence - Handling schema advice for missing information
 *
 * @author zhangshenghang
 */
@Slf4j
@Component
@lombok.RequiredArgsConstructor
public class TableRelationNode implements NodeAction {

	@org.springframework.beans.factory.annotation.Autowired(required = false)
	private com.alibaba.cloud.ai.dataagent.service.sql.AgentColumnPolicyService columnPolicyService;

	private final SchemaService schemaService;

	private final Nl2SqlService nl2SqlService;

	private final SemanticModelService semanticModelService;

	private final DatabaseUtil databaseUtil;

	private final DatasourceService datasourceService;

	private final AgentDatasourceService agentDatasourceService;

	@Override
	public Map<String, Object> apply(OverAllState state) throws Exception {

		// Get necessary input parameters
		String canonicalQuery = StateUtil.getCanonicalQuery(state);

		String evidence = StateUtil.getStringValue(state, EVIDENCE);
		String graphPaths = StateUtil.getStringValue(state, SCHEMA_GRAPH_PATHS, "");
		if (!graphPaths.isBlank()) {
			evidence += "\n授权 Schema 关联候选路径（需按问题语义选择，不能仅按最短路径）：" + graphPaths;
		}
		String multiTurn = StateUtil.getStringValue(state, MULTI_TURN_CONTEXT, "(无)");
		List<Document> tableDocuments = StateUtil.getDocumentList(state, TABLE_DOCUMENTS_FOR_SCHEMA_OUTPUT);
		List<Document> columnDocuments = StateUtil.getDocumentList(state, COLUMN_DOCUMENTS__FOR_SCHEMA_OUTPUT);
		String agentIdStr = StateUtil.getStringValue(state, AGENT_ID);

		// Execute business logic first - get final result immediately
		DbConfigBO agentDbConfig = databaseUtil.getAgentDbConfig(Long.valueOf(agentIdStr));

		AgentDatasource activeDatasource = agentDatasourceService.getCurrentAgentDatasource(Long.valueOf(agentIdStr));
		Set<String> allowedTables = normalizeAllowedTables(activeDatasource.getSelectTables());
		if (allowedTables.isEmpty()) {
			throw new IllegalStateException("Agent " + agentIdStr + " has no authorized table configuration");
		}
		var columnScope = columnPolicyService == null
				? com.alibaba.cloud.ai.dataagent.service.sql.ColumnAccessScope.disabled()
				: columnPolicyService.scope(activeDatasource);
		if (columnScope.enabled()) {
			evidence = "";
			multiTurn = "(无)";
		}
		tableDocuments = columnScope.filterTables(tableDocuments);
		columnDocuments = columnScope.filterColumns(columnDocuments);

		List<String> logicalForeignKeys = getLogicalForeignKeys(Long.valueOf(agentIdStr), tableDocuments, allowedTables);
		log.info("Found {} logical foreign keys for agent: {}", logicalForeignKeys.size(), agentIdStr);

		SchemaDTO candidateSchema = buildInitialSchema(agentIdStr, columnDocuments, tableDocuments, agentDbConfig,
				logicalForeignKeys);
		candidateSchema = columnScope.filterSchema(filterSchema(candidateSchema, allowedTables));

		Map<String, Object> resultMap = new HashMap<>();
		// 将 DB_DIALECT_TYPE 添加到 resultMap，确保它在 generator 完成时被写入 state
		resultMap.put(DB_DIALECT_TYPE, agentDbConfig.getDialectType());
		resultMap.put(TABLE_RELATION_RETRY_COUNT, 0);
		resultMap.put(TABLE_RELATION_EXCEPTION_OUTPUT, "");

		SchemaDTO authorizedCandidateSchema = candidateSchema;
		Flux<ChatResponse> schemaFlux = nl2SqlService.assessSchema(authorizedCandidateSchema, canonicalQuery, evidence,
				multiTurn, assessment -> {
					Set<String> selectedNames = normalizeAllowedTables(assessment.getSelectedTables());
					selectedNames.retainAll(allowedTables);
					SchemaDTO selectedSchema = columnScope.filterSchema(filterSchema(authorizedCandidateSchema, selectedNames));
					if (assessment.getRequirementType() == FeasibilityAssessmentOutputDTO.RequirementType.DATA_ANALYSIS
							&& selectedSchema.getTable().isEmpty()) {
						assessment.setRequirementType(FeasibilityAssessmentOutputDTO.RequirementType.SCHEMA_INSUFFICIENT);
						assessment.setSupplementalQuery(canonicalQuery);
						assessment.setContent("当前授权候选 Schema 中没有足以支持该问题的数据表。");
					}
					assessment.setSelectedTables(selectedSchema.getTable().stream().map(TableDTO::getName).toList());
					resultMap.put(TABLE_RELATION_OUTPUT, selectedSchema);
					resultMap.put(FEASIBILITY_ASSESSMENT_NODE_OUTPUT, assessment);
					resultMap.put(SCHEMA_SUPPLEMENT_QUERY,
							assessment.getSupplementalQuery() == null ? "" : assessment.getSupplementalQuery());

					// 从最终的SchemaDTO中获取表名列表
					List<String> tableNames = selectedSchema.getTable().stream().map(TableDTO::getName).toList();

					// 根据agentId和表名列表获取语义模型
					List<SemanticModel> semanticModels = columnScope.enabled() ? java.util.List.of()
						: semanticModelService.getByAgentIdAndTableNames(Long.valueOf(agentIdStr), tableNames);

					// 构建语义模型提示并存储到resultMap中
					String semanticModelPrompt = buildSemanticModelPrompt(semanticModels);
					resultMap.put(GENEGRATED_SEMANTIC_MODEL_PROMPT, semanticModelPrompt);
				});

		// Create display stream for user experience only
		Flux<ChatResponse> preFlux = Flux.create(emitter -> {
			emitter.next(ChatResponseUtil.createResponse("开始构建初始Schema..."));
			emitter.next(ChatResponseUtil.createResponse("初始Schema构建完成."));
			emitter.complete();
		});
		Flux<ChatResponse> displayFlux = preFlux.concatWith(schemaFlux).concatWith(Flux.create(emitter -> {
			emitter.next(ChatResponseUtil.createResponse("开始处理Schema选择..."));
			emitter.next(ChatResponseUtil.createResponse("Schema选择处理完成."));
			emitter.complete();
		}));

		// Use utility class to create generator, directly return business logic computed
		// result
		Flux<GraphResponse<StreamingOutput>> generator = FluxUtil.createStreamingGeneratorWithMessages(this.getClass(),
				state, v -> resultMap, displayFlux);

		// Return generator and essential state values that need to be available
		// immediately
		// DB_DIALECT_TYPE must be returned directly so it's available in state for
		// subsequent nodes
		return Map.of(TABLE_RELATION_OUTPUT, generator, DB_DIALECT_TYPE, agentDbConfig.getDialectType(),
				TABLE_RELATION_RETRY_COUNT, 0, TABLE_RELATION_EXCEPTION_OUTPUT, "");
	}

	/** Builds initial schema from column and table documents. */
	private SchemaDTO buildInitialSchema(String agentId, List<Document> columnDocuments, List<Document> tableDocuments,
			DbConfigBO agentDbConfig, List<String> logicalForeignKeys) {
		SchemaDTO schemaDTO = new SchemaDTO();

		schemaService.extractDatabaseName(schemaDTO, agentDbConfig);
		schemaService.buildSchemaFromDocuments(agentId, columnDocuments, tableDocuments, schemaDTO);

		// 将逻辑外键信息合并到 schemaDTO 的 foreignKeys 字段
		if (logicalForeignKeys != null && !logicalForeignKeys.isEmpty()) {
			List<String> existingForeignKeys = schemaDTO.getForeignKeys();
			if (existingForeignKeys == null || existingForeignKeys.isEmpty()) {
				// 如果没有现有外键，直接设置
				schemaDTO.setForeignKeys(logicalForeignKeys);
			}
			else {
				// 合并现有外键和逻辑外键
				List<String> allForeignKeys = new ArrayList<>(existingForeignKeys);
				allForeignKeys.addAll(logicalForeignKeys);
				schemaDTO.setForeignKeys(allForeignKeys);
			}
			log.info("Merged {} logical foreign keys into schema for agent: {}", logicalForeignKeys.size(), agentId);
		}

		return schemaDTO;
	}

	private Set<String> normalizeAllowedTables(List<String> tables) {
		if (tables == null) {
			return new HashSet<>();
		}
		return tables.stream().map(SchemaRecallNode::normalizeTableName).filter(name -> !name.isEmpty())
			.collect(Collectors.toCollection(HashSet::new));
	}

	private SchemaDTO filterSchema(SchemaDTO source, Set<String> allowedTables) {
		SchemaDTO filtered = new SchemaDTO();
		filtered.setName(source.getName());
		filtered.setDescription(source.getDescription());
		List<TableDTO> tables = source.getTable() == null ? new ArrayList<>()
				: source.getTable().stream()
					.filter(table -> allowedTables.contains(SchemaRecallNode.normalizeTableName(table.getName())))
					.toList();
		filtered.setTable(new ArrayList<>(tables));
		filtered.setTableCount(tables.size());
		Set<String> selected = tables.stream().map(TableDTO::getName).map(SchemaRecallNode::normalizeTableName)
			.collect(Collectors.toSet());
		List<String> foreignKeys = source.getForeignKeys() == null ? new ArrayList<>()
				: source.getForeignKeys().stream().filter(key -> foreignKeyWithinTables(key, selected)).distinct().toList();
		filtered.setForeignKeys(new ArrayList<>(foreignKeys));
		return filtered;
	}

	private boolean foreignKeyWithinTables(String foreignKey, Set<String> tables) {
		if (foreignKey == null || !foreignKey.contains("=")) {
			return false;
		}
		String[] sides = foreignKey.split("=", 2);
		return tables.contains(SchemaRecallNode.normalizeTableName(sides[0].split("\\.", 2)[0]))
				&& tables.contains(SchemaRecallNode.normalizeTableName(sides[1].split("\\.", 2)[0]));
	}

	/** 获取逻辑外键信息，并过滤只保留与当前召回表相关的外键 */
	private List<String> getLogicalForeignKeys(Long agentId, List<Document> tableDocuments, Set<String> allowedTables) {
		try {
			// 获取当前 agent 激活的数据源
			AgentDatasource agentDatasource = agentDatasourceService.getCurrentAgentDatasource(agentId);
			if (agentDatasource == null || agentDatasource.getDatasourceId() == null) {
				log.warn("No active datasource found for agent: {}", agentId);
				return Collections.emptyList();
			}

			Integer datasourceId = agentDatasource.getDatasourceId();

			// 从 tableDocuments 提取表名列表
			Set<String> recalledTableNames = tableDocuments.stream()
				.map(doc -> (String) doc.getMetadata().get("name"))
				.filter(name -> name != null && !name.isEmpty())
				.collect(Collectors.toSet());

			log.info("Recalled table names for agent {}: {}", agentId, recalledTableNames);

			// 查询该数据源的所有逻辑外键
			List<LogicalRelation> allLogicalRelations = datasourceService.getLogicalRelations(datasourceId);
			log.info("Found {} logical relations in datasource: {}", allLogicalRelations.size(), datasourceId);

			// 过滤只保留与召回表相关的外键（源表或目标表在召回列表中）
			List<String> formattedForeignKeys = allLogicalRelations.stream()
				.filter(lr -> recalledTableNames.contains(lr.getSourceTableName())
						|| recalledTableNames.contains(lr.getTargetTableName()))
				.filter(lr -> allowedTables.contains(SchemaRecallNode.normalizeTableName(lr.getSourceTableName()))
						&& allowedTables.contains(SchemaRecallNode.normalizeTableName(lr.getTargetTableName())))
				.map(lr -> String.format("%s.%s=%s.%s", lr.getSourceTableName(), lr.getSourceColumnName(),
						lr.getTargetTableName(), lr.getTargetColumnName()))
				.distinct()
				.collect(Collectors.toList());

			log.info("Filtered {} relevant logical relations for recalled tables", formattedForeignKeys.size());
			return formattedForeignKeys;
		}
		catch (Exception e) {
			log.error("Error fetching logical foreign keys for agent: {}", agentId, e);
			return Collections.emptyList();
		}
	}

}
