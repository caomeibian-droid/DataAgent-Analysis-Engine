package com.alibaba.cloud.ai.dataagent.service.schema;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Reads constraint identity and ordered column pairs without dialect-specific SQL. */
public final class StructuredForeignKeyReader {

	private StructuredForeignKeyReader() {
	}

	public static List<Map<String, Object>> read(Connection connection, String catalog, String schema,
			List<String> tables) throws SQLException {
		DatabaseMetaData metadata = connection.getMetaData();
		Map<String, List<Map<String, Object>>> groups = new LinkedHashMap<>();
		for (String table : tables) {
			try (ResultSet rows = metadata.getImportedKeys(catalog, schema, table)) {
				while (rows.next()) {
					String name = rows.getString("FK_NAME");
					String sourceCatalog = rows.getString("FKTABLE_CAT");
					String sourceSchema = rows.getString("FKTABLE_SCHEM");
					String sourceTable = rows.getString("FKTABLE_NAME");
					String targetCatalog = rows.getString("PKTABLE_CAT");
					String targetSchema = rows.getString("PKTABLE_SCHEM");
					String targetTable = rows.getString("PKTABLE_NAME");
					// An unnamed multi-column constraint cannot be distinguished from parallel FKs.
					String identity = name == null || name.isBlank() ? "UNNAMED:" + rows.getString("FKCOLUMN_NAME")
							: name;
					String key = String.join("|", safe(sourceCatalog), safe(sourceSchema), safe(sourceTable),
							identity, safe(targetCatalog), safe(targetSchema), safe(targetTable));
					Map<String, Object> pair = new LinkedHashMap<>();
					pair.put("position", rows.getInt("KEY_SEQ"));
					pair.put("from", rows.getString("FKCOLUMN_NAME"));
					pair.put("to", rows.getString("PKCOLUMN_NAME"));
					groups.computeIfAbsent(key, ignored -> new ArrayList<>()).add(pair);
				}
			}
		}
		List<Map<String, Object>> constraints = new ArrayList<>();
		for (Map.Entry<String, List<Map<String, Object>>> group : groups.entrySet()) {
			String[] parts = group.getKey().split("\\|", -1);
			group.getValue().sort(Comparator.comparingInt(pair -> ((Number) pair.get("position")).intValue()));
			Map<String, Object> constraint = new LinkedHashMap<>();
			constraint.put("fromCatalog", parts[0]);
			constraint.put("fromSchema", parts[1]);
			constraint.put("fromTable", parts[2]);
			constraint.put("name", parts[3]);
			constraint.put("toCatalog", parts[4]);
			constraint.put("toSchema", parts[5]);
			constraint.put("toTable", parts[6]);
			constraint.put("columns", group.getValue());
			constraints.add(constraint);
		}
		return constraints;
	}

	private static String safe(String value) {
		return value == null ? "" : value;
	}
}
