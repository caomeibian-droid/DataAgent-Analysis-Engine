/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.alibaba.cloud.ai.dataagent.util;

import com.alibaba.druid.DbType;
import com.alibaba.druid.sql.SQLUtils;
import com.alibaba.druid.sql.ast.SQLStatement;
import com.alibaba.druid.sql.ast.statement.SQLExprTableSource;
import com.alibaba.druid.sql.visitor.SQLASTVisitorAdapter;
import com.alibaba.druid.sql.visitor.SchemaStatVisitor;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Set;
import java.util.TreeSet;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class DruidAstLearningTest {

	@Test
	void parseSelect() {
		printStatements("SELECT", "SELECT id FROM orders", 1);
	}

	@Test
	void parseDelete() {
		printStatements("DELETE", "DELETE FROM orders WHERE id = 1", 1);
	}

	@Test
	void parseUpdate() {
		printStatements("UPDATE", "UPDATE orders SET status = 'completed' WHERE id = 1", 1);
	}

	@Test
	void parseInsert() {
		printStatements("INSERT", "INSERT INTO orders (id, status) VALUES (1, 'pending')", 1);
	}

	@Test
	void parseMultipleStatements() {
		printStatements("MULTIPLE", "SELECT id FROM orders; DELETE FROM orders WHERE id = 1;", 2);
	}

	@Test
	void compareTableVisitors() {
		String[][] examples = {
				{ "SELECT", "SELECT id FROM orders" },
				{ "JOIN", "SELECT o.id FROM orders o JOIN users u ON o.user_id = u.id" },
				{ "FROM_SUBQUERY", "SELECT t.id FROM (SELECT id FROM orders) t" },
				{ "IN_SUBQUERY", "SELECT id FROM orders WHERE user_id IN (SELECT id FROM users)" },
				{ "EXISTS_SUBQUERY", "SELECT o.id FROM orders o WHERE EXISTS (SELECT 1 FROM users u WHERE u.id = o.user_id)" },
				{ "UNION", "SELECT id FROM orders UNION ALL SELECT id FROM archived_orders" },
				{ "CTE", "WITH recent_orders AS (SELECT id FROM orders) SELECT id FROM recent_orders" },
				{ "SCHEMA_ALIAS", "SELECT o.id FROM product_db.orders AS o" }
		};
		for (String[] example : examples) {
			SQLStatement statement = SQLUtils.parseStatements(example[1], DbType.mysql).get(0);
			List<String> rawTables = new ArrayList<>();
			List<String> tableSourceDetails = new ArrayList<>();
			statement.accept(new SQLASTVisitorAdapter() {
				@Override
				public boolean visit(SQLExprTableSource source) {
					rawTables.add(source.getExpr().toString());
					tableSourceDetails.add("expr=" + source.getExpr() + ", schema=" + source.getSchema()
							+ ", alias=" + source.getAlias());
					return true;
				}
			});
			SchemaStatVisitor stats = SQLUtils.createSchemaStatVisitor(DbType.mysql);
			statement.accept(stats);
			Set<String> statTables = new TreeSet<>();
			stats.getTables().keySet().forEach(name -> statTables.add(name.getName()));
			System.out.println("TABLE_CASE: " + example[0]);
			System.out.println("SQL: " + example[1]);
			System.out.println("AST sources: " + rawTables);
			System.out.println("AST details: " + tableSourceDetails);
			System.out.println("SchemaStat tables: " + statTables);
			assertEquals(example[0].equals("CTE") ? Set.of("orders", "recent_orders") : statTables,
					new TreeSet<>(rawTables), example[0]);
			if (example[0].equals("CTE")) {
				assertEquals(Set.of("orders"), statTables);
			}
		}
	}
	private void printStatements(String label, String sql, int expectedCount) {
		List<SQLStatement> statements = SQLUtils.parseStatements(sql, DbType.mysql);
		System.out.println("Case: " + label);
		System.out.println("SQL: " + sql);
		System.out.println("Statement count: " + statements.size());
		for (int i = 0; i < statements.size(); i++) {
			System.out.println("Statement[" + i + "] type: " + statements.get(i).getClass().getName());
		}
		assertEquals(expectedCount, statements.size());
	}

}
