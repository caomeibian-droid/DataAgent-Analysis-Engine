/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 */
package com.alibaba.cloud.ai.dataagent.workflow.node;

import com.alibaba.cloud.ai.dataagent.dto.prompt.FeasibilityAssessmentOutputDTO;
import com.alibaba.cloud.ai.dataagent.util.ChatResponseUtil;
import com.alibaba.cloud.ai.dataagent.util.FluxUtil;
import com.alibaba.cloud.ai.dataagent.util.StateUtil;
import com.alibaba.cloud.ai.graph.GraphResponse;
import com.alibaba.cloud.ai.graph.OverAllState;
import com.alibaba.cloud.ai.graph.action.NodeAction;
import com.alibaba.cloud.ai.graph.streaming.StreamingOutput;
import java.util.HashMap;
import java.util.Map;
import org.springframework.ai.chat.model.ChatResponse;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Flux;

import static com.alibaba.cloud.ai.dataagent.constant.Constant.*;

/** Applies the combined assessment produced by {@link TableRelationNode}. */
@Component
public class FeasibilityAssessmentNode implements NodeAction {

	@Override
	public Map<String, Object> apply(OverAllState state) {
		FeasibilityAssessmentOutputDTO assessment = StateUtil.getObjectValue(state,
				FEASIBILITY_ASSESSMENT_NODE_OUTPUT, FeasibilityAssessmentOutputDTO.class);
		int supplementCount = StateUtil.getObjectValue(state, SCHEMA_SUPPLEMENT_COUNT, Integer.class, 0);

		Map<String, Object> output = new HashMap<>();
		output.put(FEASIBILITY_ASSESSMENT_NODE_OUTPUT, assessment);
		boolean finish = shouldFinish(assessment, supplementCount);
		String finalAnswer = finish ? finalMessage(assessment, supplementCount) : null;
		if (finish) {
			output.put(FINAL_ANSWER, finalAnswer);
		}

		Flux<ChatResponse> display = finish
				? Flux.just(ChatResponseUtil.createResponse("正在处理联合 Schema 评估结果..."),
						ChatResponseUtil.createResponse(finalAnswer),
						ChatResponseUtil.createResponse("联合 Schema 评估结果处理完成。"))
				: Flux.just(ChatResponseUtil.createResponse("正在处理联合 Schema 评估结果..."),
						ChatResponseUtil.createResponse("联合 Schema 评估结果处理完成。"));
		Flux<GraphResponse<StreamingOutput>> generator = FluxUtil.createStreamingGeneratorWithMessages(this.getClass(),
				state, ignored -> output, display);
		return Map.of(FEASIBILITY_ASSESSMENT_NODE_OUTPUT, generator);
	}

	private boolean shouldFinish(FeasibilityAssessmentOutputDTO assessment, int supplementCount) {
		if (assessment == null || assessment.getRequirementType() == null) {
			return true;
		}
		return assessment.getRequirementType() != FeasibilityAssessmentOutputDTO.RequirementType.DATA_ANALYSIS
				&& !(assessment.getRequirementType() == FeasibilityAssessmentOutputDTO.RequirementType.SCHEMA_INSUFFICIENT
						&& supplementCount == 0 && StringUtils.hasText(assessment.getSupplementalQuery()));
	}

	private String finalMessage(FeasibilityAssessmentOutputDTO assessment, int supplementCount) {
		if (assessment == null || assessment.getRequirementType() == null) {
			return "未能获得有效的 Schema 联合评估结果，当前查询已终止，请稍后重试。";
		}
		if (StringUtils.hasText(assessment.getContent())) {
			return assessment.getContent().trim();
		}
		if (assessment.getRequirementType() == FeasibilityAssessmentOutputDTO.RequirementType.SCHEMA_INSUFFICIENT
				&& supplementCount > 0) {
			return "完成一次补充召回后，当前授权 Schema 仍不足以支持该问题，查询已终止。";
		}
		return "当前查询无法继续，请补充更明确的问题或检查数据源授权配置。";
	}

}
