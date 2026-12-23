package com.alibaba.cloud.ai.dataagent.service.schema;

import org.springframework.ai.document.Document;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Immutable per-request graph built exclusively from an Agent's authorized table documents. */
public final class SchemaGraphExpander {

	public record Edge(String constraint, String from, String to, List<String> fromColumns, List<String> toColumns) {
	}

	public record Path(List<String> tables, List<Edge> edges) {
	}

	public record Result(List<Document> tables, List<Path> paths, String reason) {
	}

	public record Prepared(Map<String, Document> tables, Map<String, List<Edge>> adjacency) {
	}

	public record Limits(int maxHops, int maxPaths, int maxExplored, int maxAddedTables, int maxEstimatedCharacters) {
		public Limits {
			if (maxHops < 1 || maxPaths < 1 || maxExplored < 1 || maxAddedTables < 0 || maxEstimatedCharacters < 1) {
				throw new IllegalArgumentException("Graph limits must be positive");
			}
		}
	}

	private record Walk(List<String> tables, List<Edge> edges) {
	}

	private SchemaGraphExpander() {
	}

	public static Result expand(List<Document> corpus, List<Document> recalled, Set<String> authorized, Limits limits) {
		if (corpus == null || recalled == null || authorized == null || authorized.isEmpty()) {
			return new Result(List.of(), List.of(), "MISSING_AUTHORIZATION");
		}
		return expand(prepare(corpus, authorized), recalled, limits);
	}

	public static Prepared prepare(List<Document> corpus, Set<String> authorized) {
		Map<String, Document> tableDocs = new LinkedHashMap<>();
		for (Document doc : corpus) {
			String table = name(doc);
			if (authorized.contains(table) && !table.isEmpty()) {
				tableDocs.putIfAbsent(table, doc);
			}
		}
		Map<String, List<Edge>> adjacency = graph(tableDocs);
		Map<String, List<Edge>> immutableAdjacency = new HashMap<>();
		adjacency.forEach((table, edges) -> immutableAdjacency.put(table, List.copyOf(edges)));
		return new Prepared(Map.copyOf(tableDocs), Map.copyOf(immutableAdjacency));
	}

	public static Result expand(Prepared prepared, List<Document> recalled, Limits limits) {
		Map<String, Document> tableDocs = prepared.tables();
		List<String> terminals = recalled.stream().map(SchemaGraphExpander::name).filter(tableDocs::containsKey)
			.distinct().toList();
		if (terminals.size() < 2) {
			return new Result(terminals.stream().map(tableDocs::get).toList(), List.of(), "NO_EXPANSION_NEEDED");
		}
		if (terminals.size() - 1 > limits.maxPaths()) {
			return new Result(terminals.stream().map(tableDocs::get).toList(), List.of(), "SEARCH_LIMIT");
		}
		Map<String, List<Edge>> adjacency = prepared.adjacency();
		List<Path> alternatives = new ArrayList<>();
		Set<String> dedupe = new HashSet<>();
		int[] explored = { 0 };
		for (int j = 1; j < terminals.size() && alternatives.size() < limits.maxPaths(); j++) {
			int targetCount = terminals.size() == 2 ? limits.maxPaths() : alternatives.size() + 1;
			search(terminals.get(0), terminals.get(j), adjacency, limits, targetCount, alternatives, dedupe, explored);
		}
		if (explored[0] >= limits.maxExplored()) {
			return new Result(terminals.stream().map(tableDocs::get).toList(), alternatives, "SEARCH_LIMIT");
		}
		if (terminals.size() > 2 && alternatives.size() < terminals.size() - 1) {
			return new Result(terminals.stream().map(tableDocs::get).toList(), alternatives, "DISCONNECTED");
		}
		boolean ambiguous = terminals.size() == 2 && alternatives.size() > 1;
		Set<String> selected = new LinkedHashSet<>(terminals);
		List<Path> accepted = new ArrayList<>();
		for (Path path : alternatives) {
			Set<String> additional = new LinkedHashSet<>(path.tables());
			additional.removeAll(selected);
			if (selected.size() + additional.size() - terminals.size() > limits.maxAddedTables()) {
				continue;
			}
			int estimated = path.tables().stream().filter(additional::contains)
				.mapToInt(table -> tableDocs.get(table).getText().length()).sum();
			if (estimated > limits.maxEstimatedCharacters()) {
				continue;
			}
			selected.addAll(additional);
			accepted.add(path);
		}
		String reason = accepted.isEmpty() ? (alternatives.isEmpty() ? "DISCONNECTED" : "BUDGET_EXCEEDED")
				: ambiguous ? "AMBIGUOUS_PATH" : "EXPANDED";
		return new Result(selected.stream().map(tableDocs::get).toList(), accepted, reason);
	}

	private static Map<String, List<Edge>> graph(Map<String, Document> docs) {
		Map<String, List<Edge>> graph = new HashMap<>();
		for (Map.Entry<String, Document> item : docs.entrySet()) {
			Object structured = item.getValue().getMetadata().get("foreignKeyConstraints");
			if (structured instanceof List<?> constraints) {
				for (Object rawConstraint : constraints) {
					if (!(rawConstraint instanceof Map<?, ?> constraint)) {
						continue;
					}
					String from = normalized(String.valueOf(constraint.get("fromTable")));
					String to = normalized(String.valueOf(constraint.get("toTable")));
					if (!from.equals(item.getKey()) || !docs.containsKey(to)) {
						continue;
					}
					String sourceSchema = normalized(String.valueOf(constraint.get("fromSchema")));
					String targetSchema = normalized(String.valueOf(constraint.get("toSchema")));
					String sourceCatalog = normalized(String.valueOf(constraint.get("fromCatalog")));
					String targetCatalog = normalized(String.valueOf(constraint.get("toCatalog")));
					String documentSchema = normalized(String.valueOf(item.getValue().getMetadata().getOrDefault("schema", "")));
					String targetDocumentSchema = normalized(String.valueOf(
							docs.get(to).getMetadata().getOrDefault("schema", "")));
					if (!sourceCatalog.equals(targetCatalog) || !sourceSchema.equals(targetSchema)
							|| (!documentSchema.isEmpty() && !documentSchema.equals(sourceSchema))
							|| (!targetDocumentSchema.isEmpty() && !targetDocumentSchema.equals(targetSchema))) {
						continue;
					}
					Object rawColumns = constraint.get("columns");
					if (!(rawColumns instanceof List<?> columns) || columns.isEmpty()) {
						continue;
					}
					List<String> fromColumns = new ArrayList<>();
					List<String> toColumns = new ArrayList<>();
					for (Object rawColumn : columns) {
						if (rawColumn instanceof Map<?, ?> pair && pair.get("from") instanceof String source
								&& pair.get("to") instanceof String target) {
							fromColumns.add(source);
							toColumns.add(target);
						}
					}
					if (fromColumns.size() == columns.size()) {
						addEdge(graph, new Edge(String.valueOf(constraint.get("name")), from, to,
								List.copyOf(fromColumns), List.copyOf(toColumns)));
					}
				}
				continue;
			}
			String raw = String.valueOf(item.getValue().getMetadata().getOrDefault("foreignKey", ""));
			Map<String, Integer> endpointCounts = new HashMap<>();
			for (String fragment : raw.split("[、,]")) {
				String[] sides = fragment.trim().split("=", 2);
				if (sides.length == 2 && sides[0].contains(".") && sides[1].contains(".")) {
					String endpoint = normalized(sides[0].split("\\.", 2)[0]) + "|"
							+ normalized(sides[1].split("\\.", 2)[0]);
						endpointCounts.merge(endpoint, 1, Integer::sum);
				}
			}
			for (String fragment : raw.split("[、,]")) {
				String[] sides = fragment.trim().split("=", 2);
				if (sides.length != 2) {
					continue;
				}
				String[] left = sides[0].trim().split("\\.", 2);
				String[] right = sides[1].trim().split("\\.", 2);
				if (left.length != 2 || right.length != 2) {
					continue;
				}
				String from = normalized(left[0]);
				String to = normalized(right[0]);
				if (!docs.containsKey(from) || !docs.containsKey(to) || !from.equals(item.getKey())) {
					continue;
				}
				if (endpointCounts.getOrDefault(from + "|" + to, 0) > 1) {
					// Could be one composite constraint or several independent ones.
					continue;
				}
				// Legacy documents have no constraint identity; never infer a composite FK.
				addEdge(graph, new Edge("LEGACY_UNGROUPED", from, to, List.of(left[1].trim()),
						List.of(right[1].trim())));
			}
		}
		graph.values().forEach(edges -> edges.sort(Comparator.comparing(Edge::from).thenComparing(Edge::to)
			.thenComparing(Edge::constraint).thenComparing(edge -> edge.fromColumns().toString())));
		return graph;
	}

	private static void addEdge(Map<String, List<Edge>> graph, Edge edge) {
		graph.computeIfAbsent(edge.from(), ignored -> new ArrayList<>()).add(edge);
		if (!edge.from().equals(edge.to())) {
			graph.computeIfAbsent(edge.to(), ignored -> new ArrayList<>()).add(edge);
		}
	}

	private static void search(String start, String end, Map<String, List<Edge>> graph, Limits limits, int targetCount,
			List<Path> results, Set<String> dedupe, int[] explored) {
		ArrayDeque<Walk> queue = new ArrayDeque<>();
		queue.add(new Walk(List.of(start), List.of()));
		while (!queue.isEmpty() && results.size() < targetCount && explored[0] < limits.maxExplored()) {
			Walk current = queue.removeFirst();
			explored[0]++;
			String tail = current.tables().get(current.tables().size() - 1);
			if (tail.equals(end)) {
				String identity = String.join("→", current.tables()) + current.edges().toString();
				if (dedupe.add(identity)) {
					results.add(new Path(current.tables(), current.edges()));
				}
				continue;
			}
			if (current.edges().size() >= limits.maxHops()) {
				continue;
			}
			for (Edge edge : graph.getOrDefault(tail, List.of())) {
				if (explored[0] + queue.size() >= limits.maxExplored()) {
					explored[0] = limits.maxExplored();
					return;
				}
				String next = edge.from().equals(tail) ? edge.to() : edge.from();
				if (current.tables().contains(next)) {
					continue;
				}
				List<String> tables = new ArrayList<>(current.tables());
				tables.add(next);
				List<Edge> edges = new ArrayList<>(current.edges());
				edges.add(edge);
				queue.addLast(new Walk(List.copyOf(tables), List.copyOf(edges)));
			}
		}
	}

	private static String name(Document document) {
		return normalized(String.valueOf(document.getMetadata().getOrDefault("name", "")));
	}

	private static String normalized(String value) {
		return value == null ? "" : value.trim().toLowerCase(Locale.ROOT);
	}
}
