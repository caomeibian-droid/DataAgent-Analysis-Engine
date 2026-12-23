package com.alibaba.cloud.ai.dataagent.service.dag;

import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class DagQueryDeduplicatorTest {

	private static DagTask query(String id, String sql, String metric, String timeRange) {
		return new DagTask(id, DagPlanAdapter.SQL_QUERY, List.of(), Map.of(), id + "Out", Map.of(
			"value", sql, "metric", metric, "dimensions", "region", "filters", "paid=true",
			"time_range", timeRange, "result_semantics", "paid sales"));
	}

	@Test
	void duplicateQueryIsReusedAndDownstreamReferencesAreRewritten() {
		DagTask first = query("first", "SELECT region,sales FROM orders", "sales", "2026");
		DagTask duplicate = query("duplicate", "SELECT region,sales FROM orders", "sales", "2026");
		DagTask consumer = new DagTask("consumer", DagPlanAdapter.RANK, List.of("duplicate"),
			Map.of("current", "duplicateOut"), "rankOut", Map.of("value", "rank"));
		var result = DagQueryDeduplicator.deduplicate(List.of(first, duplicate, consumer), "agent1", "source1",
			Set.of("orders"));
		assertThat(result.merged()).isEqualTo(1);
		assertThat(result.tasks()).hasSize(2);
		assertThat(result.tasks().get(1).dependencies()).containsExactly("first");
		assertThat(result.tasks().get(1).inputRefs()).containsEntry("current", "firstOut");
	}

	@Test
	void differentSemanticScopeOrSqlNeverMerges() {
		DagTask base = query("base", "SELECT region,sales FROM orders", "sales", "2026");
		for (DagTask other : List.of(query("time", "SELECT region,sales FROM orders", "sales", "2025"),
			query("metric", "SELECT region,sales FROM orders", "net_sales", "2026"),
			query("sql", "SELECT region,sales FROM refunds", "sales", "2026"))) {
			assertThat(DagQueryDeduplicator.deduplicate(List.of(base, other), "agent1", "source1",
				Set.of("orders")).merged()).isZero();
		}
	}

	@Test
	void incompleteSemanticMetadataNeverMerges() {
		DagTask a = new DagTask("a", DagPlanAdapter.SQL_QUERY, List.of(), Map.of(), "aOut",
			Map.of("value", "SELECT 1"));
		DagTask b = new DagTask("b", DagPlanAdapter.SQL_QUERY, List.of(), Map.of(), "bOut",
			Map.of("value", "SELECT 1"));
		assertThat(DagQueryDeduplicator.deduplicate(List.of(a, b), "agent1", "source1",
			Set.of("orders")).merged()).isZero();
	}
}
