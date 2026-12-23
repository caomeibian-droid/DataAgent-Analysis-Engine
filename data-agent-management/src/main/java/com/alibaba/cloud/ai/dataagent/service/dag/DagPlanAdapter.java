package com.alibaba.cloud.ai.dataagent.service.dag;

import com.alibaba.cloud.ai.dataagent.util.JsonUtil;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Parses controlled DAG JSON separately from the legacy model Plan DTO. */
public final class DagPlanAdapter {

	public static final String SQL_QUERY = "DAG_SQL_QUERY";

	public static final String COMBINE = "DAG_COMBINE";

	public static final String YOY = "DAG_YOY";

	public static final String RANK = "DAG_RANK";

	public static final String SHARE = "DAG_SHARE";

	public static final Set<String> ALLOWED_TYPES = Set.of(SQL_QUERY, COMBINE, YOY, RANK, SHARE);

	private DagPlanAdapter() {
	}

	public static boolean isDagPlan(String json) {
		try {
			JsonNode root = JsonUtil.getObjectMapper().readTree(json);
			return root != null && "DAG".equals(root.path("plan_type").asText());
		}
		catch (com.fasterxml.jackson.core.JsonProcessingException invalid) {
			return false;
		}
	}

	public static List<DagTask> parse(String json) {
		try {
			JsonNode root = JsonUtil.getObjectMapper().readTree(json);
			if (root == null || !root.isObject()) {
				throw new IllegalArgumentException("DAG plan must be a JSON object");
			}
			JsonNode steps = root.path("execution_plan");
			if (!steps.isArray()) {
				throw new IllegalArgumentException("DAG execution_plan must be an array");
			}
			List<DagTask> tasks = new ArrayList<>();
			for (JsonNode step : steps) {
				JsonNode dependencies = step.path("depends_on");
				JsonNode refs = step.path("input_refs");
				if (!dependencies.isArray() || !refs.isObject()) {
					throw new IllegalArgumentException("Explicit DAG dependencies and input refs are required");
				}
				List<String> dependsOn = new ArrayList<>();
				dependencies.forEach(value -> dependsOn.add(value.asText()));
				Map<String, String> inputRefs = new HashMap<>();
				refs.fields().forEachRemaining(entry -> inputRefs.put(entry.getKey(), entry.getValue().asText()));
				String type = step.path("tool_to_use").asText();
				JsonNode params = step.path("tool_parameters");
				String value = params.path(SQL_QUERY.equals(type) ? "sql_query" : "instruction").asText(null);
				if ((SQL_QUERY.equals(type) && (value == null || value.isBlank()))
						|| (!SQL_QUERY.equals(type) && value == null)) {
					throw new IllegalArgumentException("Missing task parameter for " + step.path("task_id").asText());
				}
				Map<String, String> parameters = new HashMap<>();
				parameters.put("value", value);
				for (String field : List.of("metric", "dimensions", "filters", "time_range", "result_semantics")) {
					JsonNode property = params.get(field);
					if (property != null && property.isTextual()) {
						parameters.put(field, property.asText());
					}
				}
				tasks.add(new DagTask(step.path("task_id").asText(null), type, List.copyOf(dependsOn),
						Map.copyOf(inputRefs), step.path("output_key").asText(null), Map.copyOf(parameters)));
			}
			DagPlanValidator.validate(tasks, ALLOWED_TYPES, 32, 12);
			return List.copyOf(tasks);
		}
		catch (com.fasterxml.jackson.core.JsonProcessingException invalidJson) {
			throw new IllegalArgumentException("Invalid DAG JSON", invalidJson);
		}
	}
}
