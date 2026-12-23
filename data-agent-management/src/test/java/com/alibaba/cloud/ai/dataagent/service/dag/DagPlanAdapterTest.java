package com.alibaba.cloud.ai.dataagent.service.dag;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DagPlanAdapterTest {

	static final String VALID = """
			{"execution_plan":[
			 {"task_id":"current","tool_to_use":"DAG_SQL_QUERY","depends_on":[],"output_key":"currentSales","input_refs":{},"tool_parameters":{"sql_query":"SELECT 1"}},
			 {"task_id":"previous","tool_to_use":"DAG_SQL_QUERY","depends_on":[],"output_key":"previousSales","input_refs":{},"tool_parameters":{"sql_query":"SELECT 2"}},
			 {"task_id":"report","tool_to_use":"DAG_COMBINE","depends_on":["current","previous"],"output_key":"reportOut","input_refs":{"a":"currentSales","b":"previousSales"},"tool_parameters":{"instruction":"combine"}}
			]}
			""";

	@Test
	void parsesExplicitBusinessPlan() {
		assertThat(DagPlanAdapter.parse(VALID)).hasSize(3);
	}

	@Test
	void missingDependenciesAreRejectedRatherThanMadeParallel() {
		assertThatThrownBy(() -> DagPlanAdapter.parse("""
				{"execution_plan":[{"task_id":"x","tool_to_use":"DAG_SQL_QUERY","output_key":"xOut","input_refs":{},"tool_parameters":{"sql_query":"SELECT 1"}}]}
				""")).hasMessageContaining("Explicit DAG dependencies");
	}

	@Test
	void invalidResultReferenceIsRejected() {
		assertThatThrownBy(() -> DagPlanAdapter.parse(VALID.replace("\"b\":\"previousSales\"",
				"\"b\":\"absentOutput\"")))
			.hasMessageContaining("Invalid result reference");
	}
}
