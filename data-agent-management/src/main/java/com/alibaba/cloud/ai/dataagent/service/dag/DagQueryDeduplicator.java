package com.alibaba.cloud.ai.dataagent.service.dag;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Request-local, deliberately strict SQL query reuse. Uncertain equivalence never merges. */
public final class DagQueryDeduplicator {

	public record Result(List<DagTask> tasks, int merged) {
	}

	private static final List<String> SEMANTIC_FIELDS = List.of("metric", "dimensions", "filters", "time_range",
			"result_semantics");

	private DagQueryDeduplicator() {
	}

	public static Result deduplicate(List<DagTask> original, String agentId, String datasourceId,
			Set<String> authorizedTables) {
		DagPlanValidator.validate(original, DagPlanAdapter.ALLOWED_TYPES, 32, 12);
		if (agentId == null || datasourceId == null || authorizedTables == null || authorizedTables.isEmpty()) {
			throw new IllegalArgumentException("Query reuse requires complete authorization scope");
		}
		String scope = agentId + "|" + datasourceId + "|" + authorizedTables.stream().sorted().toList();
		Map<List<String>, DagTask> firstBySignature = new HashMap<>();
		Map<String, String> idAliases = new HashMap<>();
		Map<String, String> outputAliases = new HashMap<>();
		List<DagTask> retained = new ArrayList<>();
		for (DagTask task : original) {
			List<String> signature = signature(task, scope);
			DagTask existing = signature == null ? null : firstBySignature.putIfAbsent(signature, task);
			if (existing == null) {
				retained.add(task);
			}
			else {
				idAliases.put(task.id(), existing.id());
				outputAliases.put(task.outputKey(), existing.outputKey());
			}
		}
		List<DagTask> rewritten = new ArrayList<>();
		for (DagTask task : retained) {
			Set<String> dependencies = new LinkedHashSet<>();
			for (String dependency : task.dependencies()) {
				dependencies.add(idAliases.getOrDefault(dependency, dependency));
			}
			Map<String, String> refs = new LinkedHashMap<>();
			task.inputRefs().forEach((alias, output) -> refs.put(alias,
					outputAliases.getOrDefault(output, output)));
			rewritten.add(new DagTask(task.id(), task.type(), List.copyOf(dependencies), Map.copyOf(refs),
					task.outputKey(), task.parameters()));
		}
		DagPlanValidator.validate(rewritten, DagPlanAdapter.ALLOWED_TYPES, 32, 12);
		return new Result(List.copyOf(rewritten), original.size() - rewritten.size());
	}

	private static List<String> signature(DagTask task, String scope) {
		if (!DagPlanAdapter.SQL_QUERY.equals(task.type()) || !task.dependencies().isEmpty()
				|| !task.inputRefs().isEmpty()) {
			return null;
		}
		List<String> parts = new ArrayList<>();
		parts.add(scope);
		for (String field : SEMANTIC_FIELDS) {
			String value = task.parameters().get(field);
			if (value == null || value.isBlank()) {
				return null;
			}
			parts.add(value);
		}
		String sql = task.parameters().get("value");
		if (sql == null || sql.isBlank()) {
			return null;
		}
		parts.add(sql.trim()); // Exact SQL text: conservative false negatives are acceptable.
		return List.copyOf(parts);
	}
}
