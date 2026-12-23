package com.alibaba.cloud.ai.dataagent.service.dag;

import com.alibaba.cloud.ai.dataagent.dto.prompt.SqlGenerationDTO;
import com.alibaba.cloud.ai.dataagent.dto.schema.SchemaDTO;
import com.alibaba.cloud.ai.dataagent.service.nl2sql.Nl2SqlService;
import java.time.Duration;
import java.util.List;

/** Builds the same worker-side repair prompt for first execution and durable resume. */
public final class DagSqlRepairFactory {
	private DagSqlRepairFactory() { }

	public static DagBusinessTasks.SqlRepairer create(Nl2SqlService model, SchemaDTO authorizedSchema,
			String question, String evidence, String dialect, long timeoutMillis) {
		if (model == null || authorizedSchema == null) return null;
		return (task, failedSql, safeError) -> {
			if (!hasContract(task)) throw new IllegalStateException("DAG SQL repair lacks a complete task contract");
			String instruction = contract(task);
			var prompt = SqlGenerationDTO.builder().evidence(evidence).query(
					question == null || question.isBlank() ? instruction : question)
					.schemaDTO(authorizedSchema).previousStepResults("无").sql(failedSql)
					.exceptionMessage(safeError).executionDescription(instruction).dialect(dialect).build();
			return model.generateSql(prompt).collectList().map(parts -> model.sqlTrim(String.join("", parts)))
					.block(Duration.ofMillis(Math.min(timeoutMillis, 30_000)));
		};
	}

	private static boolean hasContract(DagTask task) {
		return List.of("metric", "dimensions", "filters", "time_range", "result_semantics").stream()
				.allMatch(key -> task.parameters().containsKey(key) && !task.parameters().get(key).isBlank());
	}

	private static String contract(DagTask task) {
		return "Metric=" + task.parameters().get("metric") + "; dimensions=" + task.parameters().get("dimensions")
				+ "; filters=" + task.parameters().get("filters") + "; timeRange=" + task.parameters().get("time_range")
				+ "; resultSemantics=" + task.parameters().get("result_semantics")
				+ ". Preserve output aliases and the exact metric, filters, dimensions and time range.";
	}
}
