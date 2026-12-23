/*
 * Copyright 2024-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0 (the "License");
 */
package com.alibaba.cloud.ai.dataagent.workflow.node;

import com.alibaba.cloud.ai.dataagent.dto.prompt.FeasibilityAssessmentOutputDTO;
import com.alibaba.cloud.ai.dataagent.support.GraphNodeTestSupport.NodeExecution;
import com.alibaba.cloud.ai.graph.OverAllState;
import com.alibaba.cloud.ai.graph.state.strategy.ReplaceStrategy;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static com.alibaba.cloud.ai.dataagent.constant.Constant.*;
import static com.alibaba.cloud.ai.dataagent.support.GraphNodeTestSupport.execute;
import static org.junit.jupiter.api.Assertions.*;

class FeasibilityAssessmentNodeTest {

	private FeasibilityAssessmentNode node;

	@BeforeEach
	void setUp() {
		node = new FeasibilityAssessmentNode();
	}

	private OverAllState state(FeasibilityAssessmentOutputDTO result, int count) {
		OverAllState state = new OverAllState();
		state.registerKeyAndStrategy(FEASIBILITY_ASSESSMENT_NODE_OUTPUT, new ReplaceStrategy());
		state.registerKeyAndStrategy(SCHEMA_SUPPLEMENT_COUNT, new ReplaceStrategy());
		state.registerKeyAndStrategy(FINAL_ANSWER, new ReplaceStrategy());
		state.updateState(Map.of(FEASIBILITY_ASSESSMENT_NODE_OUTPUT, result, SCHEMA_SUPPLEMENT_COUNT, count));
		return state;
	}

	private FeasibilityAssessmentOutputDTO result(FeasibilityAssessmentOutputDTO.RequirementType type,
			String content) {
		FeasibilityAssessmentOutputDTO result = new FeasibilityAssessmentOutputDTO();
		result.setRequirementType(type);
		result.setContent(content);
		result.setLanguage("zh-CN");
		return result;
	}

	@Test
	void dataAnalysisDoesNotWriteFinalAnswer() throws Exception {
		NodeExecution execution = execute(node.apply(state(
				result(FeasibilityAssessmentOutputDTO.RequirementType.DATA_ANALYSIS, "查询订单"), 0)),
				FEASIBILITY_ASSESSMENT_NODE_OUTPUT);
		assertFalse(execution.finalResult().containsKey(FINAL_ANSWER));
		assertTrue(execution.streamedText().contains("联合 Schema 评估结果处理完成"));
	}

	@Test
	void clarificationPreservesFinalAnswer() throws Exception {
		NodeExecution execution = execute(node.apply(state(
				result(FeasibilityAssessmentOutputDTO.RequirementType.NEED_CLARIFICATION, "请确认比较时间范围。"), 0)),
				FEASIBILITY_ASSESSMENT_NODE_OUTPUT);
		assertEquals("请确认比较时间范围。", execution.finalResult().get(FINAL_ANSWER));
	}

	@Test
	void firstSchemaGapWithQueryDoesNotFinishBeforeSupplement() throws Exception {
		FeasibilityAssessmentOutputDTO result = result(
				FeasibilityAssessmentOutputDTO.RequirementType.SCHEMA_INSUFFICIENT, "缺少订单明细表");
		result.setSupplementalQuery("订单明细 商品 关联");
		NodeExecution execution = execute(node.apply(state(result, 0)), FEASIBILITY_ASSESSMENT_NODE_OUTPUT);
		assertFalse(execution.finalResult().containsKey(FINAL_ANSWER));
	}

	@Test
	void secondSchemaGapEndsWithExplanation() throws Exception {
		FeasibilityAssessmentOutputDTO result = result(
				FeasibilityAssessmentOutputDTO.RequirementType.SCHEMA_INSUFFICIENT, "仍缺少订单明细表");
		result.setSupplementalQuery("订单明细");
		NodeExecution execution = execute(node.apply(state(result, 1)), FEASIBILITY_ASSESSMENT_NODE_OUTPUT);
		assertEquals("仍缺少订单明细表", execution.finalResult().get(FINAL_ANSWER));
		assertTrue(execution.streamedText().contains("仍缺少订单明细表"));
	}

}
