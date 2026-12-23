package com.alibaba.cloud.ai.dataagent.workflow.node;

import com.alibaba.cloud.ai.dataagent.service.llm.LlmService;
import com.alibaba.cloud.ai.dataagent.util.ChatResponseUtil;
import com.alibaba.cloud.ai.graph.OverAllState;
import com.alibaba.cloud.ai.graph.state.strategy.ReplaceStrategy;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import static com.alibaba.cloud.ai.dataagent.constant.Constant.*;
import static com.alibaba.cloud.ai.dataagent.support.GraphNodeTestSupport.execute;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;
import reactor.core.publisher.Flux;

class DagPlannerNodeTest {

	@Test
	void controlledPlanEntersExistingPlannerGraphPathWithoutModelCall() throws Exception {
		LlmService llm = mock(LlmService.class);
		PlannerNode node = new PlannerNode(llm);
		ReflectionTestUtils.setField(node, "dagEnabled", true);
		OverAllState state = new OverAllState();
		state.registerKeyAndStrategy(DAG_PLAN_INPUT, new ReplaceStrategy());
		state.registerKeyAndStrategy(PLANNER_NODE_OUTPUT, new ReplaceStrategy());
		state.registerKeyAndStrategy(IS_ONLY_NL2SQL, new ReplaceStrategy());
		state.updateState(Map.of(DAG_PLAN_INPUT, "{\"execution_plan\":[]}", IS_ONLY_NL2SQL, false));
		var execution = execute(node.apply(state), PLANNER_NODE_OUTPUT);
		assertThat(execution.finalResult().get(PLANNER_NODE_OUTPUT)).isEqualTo("{\"execution_plan\":[]}");
		verifyNoInteractions(llm);
	}

	@Test
	void modelProducedDagIsValidatedAndRoutedWithoutRawSqlEndpoint() throws Exception {
		LlmService llm = mock(LlmService.class);
		PlannerNode planner = new PlannerNode(llm);
		ReflectionTestUtils.setField(planner, "dagEnabled", true);
		OverAllState state = new OverAllState();
		for (String key : new String[] { PLANNER_NODE_OUTPUT, QUERY_ENHANCE_NODE_OUTPUT, TABLE_RELATION_OUTPUT,
				EVIDENCE, IS_ONLY_NL2SQL, DAG_PLAN_INPUT }) {
			state.registerKeyAndStrategy(key, new ReplaceStrategy());
		}
		state.updateState(Map.of(QUERY_ENHANCE_NODE_OUTPUT,
				new java.util.HashMap<>(Map.of("canonical_query", "分析地区销售", "expanded_queries", java.util.List.of())),
				TABLE_RELATION_OUTPUT, new java.util.HashMap<>(Map.of("name", "shop", "table", java.util.List.of(),
					"foreignKeys", java.util.List.of())),
				EVIDENCE, "地区销售", IS_ONLY_NL2SQL, false));
		String generated = """
				{"plan_type":"DAG","execution_plan":[{"task_id":"sales","tool_to_use":"DAG_SQL_QUERY","depends_on":[],"output_key":"salesOut","input_refs":{},"tool_parameters":{"sql_query":"SELECT region, SUM(amount) AS sales FROM orders GROUP BY region"}}]}
				""";
		when(llm.callUser(anyString())).thenReturn(Flux.just(ChatResponseUtil.createPureResponse(generated)));
		var plannerResult = execute(planner.apply(state), PLANNER_NODE_OUTPUT);
		state.updateState(Map.of(PLANNER_NODE_OUTPUT, plannerResult.finalResult().get(PLANNER_NODE_OUTPUT)));
		PlanExecutorNode planExecutor = new PlanExecutorNode();
		ReflectionTestUtils.setField(planExecutor, "dagEnabled", true);
		assertThat(planExecutor.apply(state).get(PLAN_NEXT_NODE)).isEqualTo(DAG_EXECUTION_NODE);
		verify(llm, times(1)).callUser(anyString());
	}
}
