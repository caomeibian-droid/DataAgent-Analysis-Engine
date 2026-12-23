package com.alibaba.cloud.ai.dataagent.service.dag;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Fail-closed validation before any task is submitted. */
public final class DagPlanValidator {

	private DagPlanValidator() {
	}

	public static void validate(List<DagTask> tasks, Set<String> allowedTypes, int maxNodes, int maxDepth) {
		if (tasks == null || tasks.isEmpty() || tasks.size() > maxNodes) {
			throw new IllegalArgumentException("DAG node count must be between 1 and " + maxNodes);
		}
		Map<String, DagTask> byId = new HashMap<>();
		Map<String, String> outputOwners = new HashMap<>();
		for (DagTask task : tasks) {
			if (task == null || !identifier(task.id()) || !identifier(task.outputKey())) {
				throw new IllegalArgumentException("Task id and output key are required identifiers");
			}
			if (byId.putIfAbsent(task.id(), task) != null) {
				throw new IllegalArgumentException("Duplicate task id: " + task.id());
			}
			if (outputOwners.putIfAbsent(task.outputKey(), task.id()) != null) {
				throw new IllegalArgumentException("Duplicate output key: " + task.outputKey());
			}
			if (!allowedTypes.contains(task.type())) {
				throw new IllegalArgumentException("Unsupported task type: " + task.type());
			}
			if (task.dependencies() == null || task.inputRefs() == null || task.parameters() == null) {
				throw new IllegalArgumentException("Missing task dependencies, input refs or parameters: " + task.id());
			}
			if (DagPlanAdapter.YOY.equals(task.type())
					&& (!task.inputRefs().containsKey("current") || !task.inputRefs().containsKey("previous"))) {
				throw new IllegalArgumentException("YOY task requires current and previous inputs: " + task.id());
			}
			if ((DagPlanAdapter.RANK.equals(task.type()) || DagPlanAdapter.SHARE.equals(task.type()))
					&& !task.inputRefs().containsKey("current")) {
				throw new IllegalArgumentException("Metric task requires current input: " + task.id());
			}
			if (task.dependencies().size() != new HashSet<>(task.dependencies()).size()) {
				throw new IllegalArgumentException("Duplicate dependency in task: " + task.id());
			}
		}
		Map<String, Integer> remaining = new HashMap<>();
		Map<String, List<String>> children = new HashMap<>();
		Map<String, Integer> depth = new HashMap<>();
		for (DagTask task : tasks) {
			remaining.put(task.id(), task.dependencies().size());
			depth.put(task.id(), 1);
			for (String dependency : task.dependencies()) {
				if (!byId.containsKey(dependency) || dependency.equals(task.id())) {
					throw new IllegalArgumentException("Unknown or self dependency " + dependency + " in " + task.id());
				}
				children.computeIfAbsent(dependency, ignored -> new ArrayList<>()).add(task.id());
			}
			for (String referencedOutput : task.inputRefs().values()) {
				String owner = outputOwners.get(referencedOutput);
				if (owner == null || !task.dependencies().contains(owner)) {
					throw new IllegalArgumentException("Invalid result reference " + referencedOutput + " in " + task.id());
				}
			}
		}
		ArrayDeque<String> ready = new ArrayDeque<>();
		remaining.forEach((id, count) -> {
			if (count == 0) {
				ready.add(id);
			}
		});
		int visited = 0;
		while (!ready.isEmpty()) {
			String id = ready.removeFirst();
			visited++;
			for (String child : children.getOrDefault(id, List.of())) {
				depth.put(child, Math.max(depth.get(child), depth.get(id) + 1));
				if (depth.get(child) > maxDepth) {
					throw new IllegalArgumentException("DAG depth exceeds " + maxDepth);
				}
				int next = remaining.merge(child, -1, Integer::sum);
				if (next == 0) {
					ready.add(child);
				}
			}
		}
		if (visited != tasks.size()) {
			throw new IllegalArgumentException("DAG contains a cycle");
		}
	}

	private static boolean identifier(String value) {
		return value != null && value.matches("[A-Za-z][A-Za-z0-9_]{0,63}");
	}
}
