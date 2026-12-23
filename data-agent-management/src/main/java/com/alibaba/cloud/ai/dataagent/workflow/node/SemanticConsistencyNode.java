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

import com.alibaba.cloud.ai.dataagent.util.FluxUtil;
import com.alibaba.cloud.ai.dataagent.util.SqlUtil;
import com.alibaba.cloud.ai.dataagent.service.sql.SqlSafetyPolicy;
import com.alibaba.cloud.ai.dataagent.service.datasource.AgentDatasourceService;
import com.alibaba.cloud.ai.dataagent.entity.AgentDatasource;
import com.alibaba.cloud.ai.dataagent.util.StateUtil;
import com.alibaba.cloud.ai.dataagent.dto.datasource.SqlRetryDto;
import com.alibaba.cloud.ai.dataagent.dto.prompt.SemanticConsistencyDTO;
import com.alibaba.cloud.ai.dataagent.dto.prompt.SemanticConsistencyOutputDTO;
import com.alibaba.cloud.ai.dataagent.dto.schema.SchemaDTO;
import com.alibaba.cloud.ai.dataagent.service.nl2sql.Nl2SqlService;
import com.alibaba.cloud.ai.graph.GraphResponse;
import com.alibaba.cloud.ai.graph.OverAllState;
import com.alibaba.cloud.ai.graph.action.NodeAction;
import com.alibaba.cloud.ai.graph.streaming.StreamingOutput;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.ai.chat.model.ChatResponse;
import org.springframework.ai.converter.BeanOutputConverter;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;

import java.util.HashSet;
import java.util.Map;
import java.util.Optional;

import static com.alibaba.cloud.ai.dataagent.constant.Constant.*;
import static com.alibaba.cloud.ai.dataagent.util.PlanProcessUtil.getCurrentExecutionStepInstruction;
import static com.alibaba.cloud.ai.dataagent.prompt.PromptHelper.buildMixMacSqlDbPrompt;

/**
 * Semantic consistency validation node that checks SQL query semantic consistency.
 *
 * This node is responsible for: - Validating SQL query semantic consistency against
 * schema and evidence - Providing validation results for query refinement - Handling
 * validation failures with recommendations - Managing step progression in execution plan
 *
 * @author zhangshenghang
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SemanticConsistencyNode implements NodeAction {

	@org.springframework.beans.factory.annotation.Value("${spring.ai.alibaba.data-agent.max-sql-repair-model-calls:12}")
	private int maxRequestSqlModelCalls = 12;

	private static final BeanOutputConverter<SemanticConsistencyOutputDTO> OUTPUT_CONVERTER = new BeanOutputConverter<>(
			SemanticConsistencyOutputDTO.class);

	private final Nl2SqlService nl2SqlService;

	private final AgentDatasourceService agentDatasourceService;

	private final SqlSafetyPolicy sqlSafetyPolicy;

	@org.springframework.beans.factory.annotation.Autowired(required = false)
	private com.alibaba.cloud.ai.dataagent.service.sql.AgentColumnPolicyService columnPolicyService;

	@Override
	public Map<String, Object> apply(OverAllState state) throws Exception {

		// Get necessary input parameters
		String evidence = StateUtil.getStringValue(state, EVIDENCE);
		SchemaDTO schemaDTO = StateUtil.getObjectValue(state, TABLE_RELATION_OUTPUT, SchemaDTO.class);
		String dialect = StateUtil.getStringValue(state, DB_DIALECT_TYPE);
		// Get current execution step and SQL query
		String sql = StateUtil.getStringValue(state, SQL_GENERATE_OUTPUT);
		String userQuery = StateUtil.getCanonicalQuery(state);

		SqlUtil.ParsedSql parsed = SqlUtil.parseGeneratedSql(sql, dialect);
		Optional<String> structuralValidationError = parsed.error();
		if (structuralValidationError.isPresent()) {
			return buildStructuralValidationFailure(state, sql, structuralValidationError.get());
		}

		Optional<String> scopeError;
		com.alibaba.cloud.ai.dataagent.service.sql.ColumnAccessScope columns;
		try {
			Long agentId = Long.valueOf(StateUtil.getStringValue(state, AGENT_ID));
			AgentDatasource active = agentDatasourceService.getCurrentAgentDatasource(agentId);
			if (active == null || active.getDatasourceId() == null || active.getDatasource() == null
					|| active.getSelectTables() == null) {
				return buildStructuralValidationFailure(state, sql, "Missing configured datasource scope");
			}
			columns = columnPolicyService == null
					? com.alibaba.cloud.ai.dataagent.service.sql.ColumnAccessScope.disabled() : columnPolicyService.scope(active);
			scopeError = sqlSafetyPolicy.validate(parsed, active.getDatasource().getDatabaseName(),
					new HashSet<>(active.getSelectTables()), active.getDatasource().getConnectionUrl(), columns);
		}
		catch (RuntimeException ex) {
			return buildStructuralValidationFailure(state, sql, "Unable to load configured table scope");
		}
		if (scopeError.isPresent()) {
			return buildStructuralValidationFailure(state, sql, scopeError.get());
		}
		schemaDTO = columns.filteredCopy(schemaDTO);
		if (columns.enabled()) evidence = "";
		int requestCalls = state.value(SQL_REPAIR_MODEL_CALLS, 0);
		if (requestCalls >= maxRequestSqlModelCalls) {
			String reason = "请求级 SQL 模型调用预算已用尽";
			var generator = FluxUtil.createStreamingGeneratorWithMessages(this.getClass(), state,
					ignored -> Map.of(SEMANTIC_CONSISTENCY_NODE_OUTPUT, false,
							SQL_EXECUTION_TERMINAL_ERROR, reason), Flux.empty());
			return Map.of(SEMANTIC_CONSISTENCY_NODE_OUTPUT, generator);
		}

		SemanticConsistencyDTO semanticConsistencyDTO = SemanticConsistencyDTO.builder()
			.dialect(dialect)
			.sql(sql)
			.executionDescription(getCurrentExecutionStepInstruction(state))
			.schemaInfo(buildMixMacSqlDbPrompt(schemaDTO, true))
			.userQuery(userQuery)
			.evidence(evidence)
			.build();
		log.debug("Starting semantic consistency validation - SQL: {}", sql);
		Flux<ChatResponse> validationResultFlux = nl2SqlService.performSemanticConsistency(semanticConsistencyDTO);

		Flux<GraphResponse<StreamingOutput>> generator = FluxUtil.createStreamingGeneratorWithMessages(this.getClass(),
				state, "开始语义一致性校验", "语义一致性校验完成", validationResult -> {
					SemanticConsistencyOutputDTO output = OUTPUT_CONVERTER.convert(validationResult);
					Map<String, Object> result = new java.util.HashMap<>(
							buildValidationResult(output.isPassed(), output.getReason()));
					result.put(SQL_REPAIR_MODEL_CALLS, requestCalls + 1);
					log.debug("[{}] Semantic consistency validation result: {}, passed: {}",
							this.getClass().getSimpleName(), output.getReason(), output.isPassed());
					return result;
				}, validationResultFlux);

		return Map.of(SEMANTIC_CONSISTENCY_NODE_OUTPUT, generator);
	}

	private Map<String, Object> buildStructuralValidationFailure(OverAllState state, String sql, String reason) {
		log.warn("Generated SQL failed structural validation - reason: {}, SQL: {}", reason, sql);
		Map<String, Object> result = buildValidationResult(false, reason);
		Flux<GraphResponse<StreamingOutput>> generator = FluxUtil.createStreamingGeneratorWithMessages(this.getClass(),
				state, "开始SQL结构校验", "SQL结构校验未通过，准备重新生成", ignored -> result, Flux.empty());
		return Map.of(SEMANTIC_CONSISTENCY_NODE_OUTPUT, generator);
	}

	/**
	 * Build validation result
	 */
	private Map<String, Object> buildValidationResult(boolean passed, String validationResult) {
		if (passed) {
			return Map.of(SEMANTIC_CONSISTENCY_NODE_OUTPUT, true);
		}
		else {
			return Map.of(SEMANTIC_CONSISTENCY_NODE_OUTPUT, false, SQL_REGENERATE_REASON,
					SqlRetryDto.semantic(validationResult));
		}
	}

}
