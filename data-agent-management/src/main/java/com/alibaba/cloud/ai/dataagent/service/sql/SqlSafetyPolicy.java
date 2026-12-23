/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.alibaba.cloud.ai.dataagent.service.sql;

import com.alibaba.cloud.ai.dataagent.util.SqlUtil.ParsedSql;
import com.alibaba.druid.DbType;
import com.alibaba.druid.sql.SQLUtils;
import com.alibaba.druid.sql.ast.SQLExpr;
import com.alibaba.druid.sql.ast.expr.SQLIdentifierExpr;
import com.alibaba.druid.sql.ast.expr.SQLPropertyExpr;
import com.alibaba.druid.sql.ast.statement.SQLExprTableSource;
import com.alibaba.druid.sql.ast.statement.SQLSelectQueryBlock;
import com.alibaba.druid.sql.ast.statement.SQLSelectStatement;
import com.alibaba.druid.sql.ast.statement.SQLWithSubqueryClause;
import com.alibaba.druid.sql.visitor.SQLASTVisitorAdapter;
import com.alibaba.druid.sql.visitor.SchemaStatVisitor;
import org.springframework.stereotype.Component;

import java.util.HashSet;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;

/** Application table boundary; not a complete SQL sandbox. H2 identifier folding requires explicit connection settings. */
@Component
public class SqlSafetyPolicy {

	public Optional<String> validate(ParsedSql parsed, String schema, Set<String> allowedTables) {
		return validate(parsed, schema, allowedTables, null);
	}

	public Optional<String> validate(ParsedSql parsed, String schema, Set<String> allowedTables, String connectionUrl) {
		return validate(parsed, schema, allowedTables, connectionUrl, ColumnAccessScope.disabled());
	}

	public Optional<String> validate(ParsedSql parsed, String schema, Set<String> allowedTables, String connectionUrl,
			ColumnAccessScope columns) {
		if (columns == null) return Optional.of("Missing column authorization context");
		Optional<String> tables = validateTables(parsed, schema, allowedTables, connectionUrl);
		if (tables.isPresent() || !columns.enabled()) return tables;
		try {
			// Quoted identifiers can distinguish case in H2; reject until dialect-specific resolution is available.
			if (parsed.statement().toString().contains("\"")) return Optional.of("Quoted columns are unsupported by column policy");
			SchemaStatVisitor stats = SQLUtils.createSchemaStatVisitor(parsed.dialect());
			parsed.statement().accept(stats);
			if (stats.getColumns().isEmpty() || hasAmbiguousUnqualifiedColumn(parsed.statement())) {
				return Optional.of("Unable to reliably resolve column source");
			}
			for (var column : stats.getColumns()) {
				String table = ColumnAccessScope.normalize(column.getTable());
				if (table.contains(".")) table = table.substring(table.lastIndexOf('.') + 1);
				String name = ColumnAccessScope.normalize(column.getName());
				if ("*".equals(name) || table.isBlank() || !columns.allows(table, name)) {
					return Optional.of("Column access denied or wildcard is unsupported by column policy");
				}
			}
			return Optional.empty();
		}
		catch (RuntimeException error) {
			return Optional.of("Unable to reliably resolve column source");
		}
	}

	private Optional<String> validateTables(ParsedSql parsed, String schema, Set<String> allowedTables, String connectionUrl) {
		boolean h2 = parsed.dialect() == DbType.h2;
		if (h2 && !supportedH2Settings(connectionUrl)) {
			return Optional.of("Missing or unsupported H2 identifier settings");
		}
		if (parsed.error().isPresent()) {
			return parsed.error();
		}
		if ((parsed.dialect() != DbType.mysql && parsed.dialect() != DbType.h2)
				|| !(parsed.statement() instanceof SQLSelectStatement)) {
			return Optional.of("Unsupported SQL dialect or statement");
		}
		if (!validIdentifier(schema) || allowedTables == null || allowedTables.isEmpty()
				|| allowedTables.stream().anyMatch(name -> !validIdentifier(name))) {
			return Optional.of("Missing or invalid configured table scope");
		}
		try {
			Set<String> references = new HashSet<>();
			boolean[] invalid = { false };
			parsed.statement().accept(new SQLASTVisitorAdapter() {
				@Override
				public boolean visit(SQLWithSubqueryClause clause) {
					invalid[0] = true; // CTE scope resolution is deliberately unsupported in phase one.
					return false;
				}

				@Override
				public boolean visit(SQLExprTableSource source) {
					SQLExpr expr = source.getExpr();
					String table = null;
					if (expr instanceof SQLIdentifierExpr identifier) {
						table = resolveIdentifier(identifier.getName(), h2);
					}
					else if (expr instanceof SQLPropertyExpr property
							&& property.getOwner() instanceof SQLIdentifierExpr owner) {
						invalid[0] |= !schema.equals(resolveIdentifier(owner.getName(), h2));
						table = resolveIdentifier(property.getName(), h2);
					}
					if (!validIdentifier(table) || !allowedTables.contains(table)) {
						invalid[0] = true;
					}
					references.add(expr.toString());
					return true;
				}
			});
			SchemaStatVisitor stats = SQLUtils.createSchemaStatVisitor(parsed.dialect());
			parsed.statement().accept(stats);
			// The raw visitor enforces identifiers; statistics provide an independent coverage check.
			if (invalid[0] || references.isEmpty() || stats.getTables().size() != references.size()) {
				return Optional.of("Table access denied or unsupported table syntax (including CTE)");
			}
			return Optional.empty();
		}
		catch (RuntimeException ex) {
			return Optional.of("Unable to reliably resolve table access");
		}
	}

	private static boolean hasAmbiguousUnqualifiedColumn(com.alibaba.druid.sql.ast.SQLStatement statement) {
		boolean[] ambiguous = { false };
		statement.accept(new SQLASTVisitorAdapter() {
			@Override
			public boolean visit(SQLIdentifierExpr identifier) {
				if (identifier.getParent() instanceof SQLExprTableSource
						|| identifier.getParent() instanceof SQLPropertyExpr) return true;
				SQLSelectQueryBlock block = null;
				for (var parent = identifier.getParent(); parent != null; parent = parent.getParent()) {
					if (parent instanceof SQLSelectQueryBlock query) { block = query; break; }
				}
				if (block == null || block.getFrom() == null) { ambiguous[0] = true; return true; }
				int[] sources = { 0 };
				block.getFrom().accept(new SQLASTVisitorAdapter() {
					@Override public boolean visit(SQLExprTableSource source) { sources[0]++; return true; }
				});
				if (sources[0] != 1) ambiguous[0] = true;
				return true;
			}
		});
		return ambiguous[0];
	}

	private static boolean validIdentifier(String name) {
		return name != null && name.matches("[A-Za-z_][A-Za-z0-9_]*");
	}

	private static boolean supportedH2Settings(String url) {
		if (url == null || !url.startsWith("jdbc:h2:")) {
			return false;
		}
		java.util.Map<String, String> settings = new java.util.HashMap<>();
		String[] parts = url.split(";", -1);
		for (int i = 1; i < parts.length; i++) {
			String[] pair = parts[i].split("=", 2);
			if (pair.length == 2) {
				String key = pair[0].trim().toUpperCase(Locale.ROOT);
				if (settings.putIfAbsent(key, pair[1].trim()) != null) {
					return false;
				}
			}
		}
		return "true".equalsIgnoreCase(settings.get("DATABASE_TO_LOWER"))
				&& "MySQL".equalsIgnoreCase(settings.get("MODE"))
				&& "false".equalsIgnoreCase(settings.getOrDefault("CASE_INSENSITIVE_IDENTIFIERS", "false"))
				&& "false".equalsIgnoreCase(settings.getOrDefault("DATABASE_TO_UPPER", "false"));
	}

	private static String resolveIdentifier(String name, boolean h2) {
		if (name == null) {
			return null;
		}
		if (h2 && name.length() >= 2 && name.startsWith("\"") && name.endsWith("\"")) {
			return name.substring(1, name.length() - 1);
		}
		if (name.length() >= 2 && name.startsWith("`") && name.endsWith("`")) {
			name = name.substring(1, name.length() - 1);
		}
		return h2 ? name.toLowerCase(Locale.ROOT) : name;
	}
}
