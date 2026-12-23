package com.alibaba.cloud.ai.dataagent.service.sql;

import com.alibaba.cloud.ai.dataagent.dto.schema.SchemaDTO;
import com.alibaba.cloud.ai.dataagent.util.JsonUtil;
import org.springframework.ai.document.Document;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.LinkedHashSet;

/** Immutable Agent/datasource column grant snapshot. Enabled with zero grants denies every column. */
public record ColumnAccessScope(boolean enabled, Map<String, Set<String>> grants) {

	public ColumnAccessScope {
		Map<String, Set<String>> copy = new HashMap<>();
		if (grants != null) grants.forEach((table, columns) -> copy.put(normalize(table),
				columns.stream().map(ColumnAccessScope::normalize).collect(java.util.stream.Collectors.toUnmodifiableSet())));
		grants = Map.copyOf(copy);
	}

	public static ColumnAccessScope disabled() {
		return new ColumnAccessScope(false, Map.of());
	}

	public boolean allows(String table, String column) {
		return !enabled || grants.getOrDefault(normalize(table), Set.of()).contains(normalize(column));
	}

	public Set<String> authorizationTokens(Set<String> tables) {
		Set<String> tokens = new LinkedHashSet<>(tables);
		if (enabled) {
			tokens.add("@column-policy-enabled");
			grants.forEach((table, columns) -> columns.forEach(column -> tokens.add(table + "." + column)));
		}
		return Set.copyOf(tokens);
	}

	public List<Document> filterColumns(List<Document> documents) {
		if (!enabled) return documents;
		return documents.stream().filter(doc -> allows(
				String.valueOf(doc.getMetadata().getOrDefault("tableName", doc.getMetadata().getOrDefault("table_name", ""))),
				String.valueOf(doc.getMetadata().getOrDefault("name", "")))).toList();
	}

	public List<Document> filterTables(List<Document> documents) {
		if (!enabled) return documents;
		return documents.stream().map(this::filterTable).toList();
	}

	private Document filterTable(Document doc) {
		String name = String.valueOf(doc.getMetadata().getOrDefault("name", ""));
		Map<String, Object> meta = new HashMap<>(doc.getMetadata());
		meta.put("description", "");
		Object keys = meta.get("primaryKey");
		if (keys instanceof List<?> list) {
			meta.put("primaryKey", list.stream().filter(key -> allows(name, String.valueOf(key))).toList());
		}
		Object structured = meta.get("foreignKeyConstraints");
		if (structured instanceof List<?> constraints) {
			List<Object> safe = new ArrayList<>();
			for (Object raw : constraints) {
				if (!(raw instanceof Map<?, ?> constraint) || !(constraint.get("columns") instanceof List<?> pairs)
						|| pairs.isEmpty()) continue;
				String from = String.valueOf(constraint.get("fromTable"));
				String to = String.valueOf(constraint.get("toTable"));
				boolean permitted = pairs.stream().allMatch(pair -> pair instanceof Map<?, ?> columns
						&& allows(from, String.valueOf(columns.get("from")))
						&& allows(to, String.valueOf(columns.get("to"))));
				if (permitted) safe.add(constraint);
			}
			meta.put("foreignKeyConstraints", List.copyOf(safe));
		}
		String rawForeignKeys = String.valueOf(meta.getOrDefault("foreignKey", ""));
		List<String> safeLegacy = new ArrayList<>();
		for (String part : rawForeignKeys.split("[、,]")) {
			String[] sides = part.trim().split("=", 2);
			if (sides.length != 2) continue;
			String[] left = sides[0].trim().split("\\.", 2);
			String[] right = sides[1].trim().split("\\.", 2);
			if (left.length == 2 && right.length == 2 && allows(left[0], left[1]) && allows(right[0], right[1])) {
				safeLegacy.add(part.trim());
			}
		}
		meta.put("foreignKey", String.join("、", safeLegacy));
		return new Document(name, meta);
	}

	public SchemaDTO filterSchema(SchemaDTO schema) {
		if (!enabled || schema == null) return schema;
		schema.setDescription("");
		if (schema.getTable() != null) schema.getTable().forEach(table -> {
			String name = table.getName();
			table.setDescription("");
			table.setColumn(table.getColumn() == null ? List.of() : table.getColumn().stream()
					.filter(column -> allows(name, column.getName())).toList());
			table.setPrimaryKeys(table.getPrimaryKeys() == null ? List.of() : table.getPrimaryKeys().stream()
					.filter(key -> allows(name, key)).toList());
		});
		if (schema.getForeignKeys() != null) {
			List<String> safe = new ArrayList<>();
			for (String relation : schema.getForeignKeys()) {
				String[] sides = relation.split("=", 2);
				if (sides.length != 2) continue;
				String[] left = sides[0].trim().split("\\.", 2);
				String[] right = sides[1].trim().split("\\.", 2);
				if (left.length == 2 && right.length == 2 && allows(left[0], left[1]) && allows(right[0], right[1]))
					safe.add(relation);
			}
			schema.setForeignKeys(safe);
		}
		return schema;
	}

	public SchemaDTO filteredCopy(SchemaDTO schema) {
		return schema == null ? null : filterSchema(JsonUtil.getObjectMapper().convertValue(schema, SchemaDTO.class));
	}

	public static String normalize(String name) {
		return name == null ? "" : name.replace("`", "").replace("\"", "").toLowerCase(Locale.ROOT).trim();
	}
}
