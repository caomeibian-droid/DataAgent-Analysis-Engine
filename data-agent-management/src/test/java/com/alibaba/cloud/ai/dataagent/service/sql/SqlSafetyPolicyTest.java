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

import com.alibaba.cloud.ai.dataagent.util.SqlUtil;
import org.junit.jupiter.api.Test;
import java.util.Set;
import static org.junit.jupiter.api.Assertions.*;

class SqlSafetyPolicyTest {
	private final SqlSafetyPolicy policy = new SqlSafetyPolicy();

	@Test
	void allowedTablesAcrossBothDialects() {
		for (String dialect : new String[] { "mysql", "h2" }) {
			for (String sql : new String[] {
					"SELECT id FROM orders", "SELECT id FROM `orders`",
					"SELECT o.id FROM product_db.orders o",
					"SELECT o.id FROM orders o JOIN users u ON o.user_id=u.id",
					"SELECT id FROM (SELECT id FROM orders) q",
					"SELECT id FROM orders WHERE user_id IN (SELECT id FROM users)",
					"SELECT id FROM orders WHERE EXISTS (SELECT 1 FROM users)",
					"SELECT id FROM orders UNION SELECT id FROM users" }) {
				assertTrue(policy.validate(SqlUtil.parseGeneratedSql(sql, dialect), "product_db",
						Set.of("orders", "users"), "jdbc:h2:mem:test;DATABASE_TO_LOWER=true;MODE=MySQL").isEmpty(), dialect + ": " + sql);
			}
		}
	}

	@Test
	void deniesUnknownTablesSchemasAndUnsupportedSyntax() {
		for (String dialect : new String[] { "mysql", "h2" }) {
			for (String sql : new String[] {
					"SELECT * FROM secrets", "SELECT * FROM other.orders",
					"SELECT * FROM OTHER.orders",
					"SELECT * FROM `other`.`orders`", "SELECT * FROM a.b.orders",
					"SELECT * FROM orders WHERE EXISTS (SELECT 1 FROM secrets)",
					"SELECT * FROM (SELECT * FROM secrets) x",
					"SELECT id FROM orders UNION SELECT id FROM secrets",
					"WITH q AS (SELECT * FROM orders) SELECT * FROM q",
					"WITH orders AS (SELECT * FROM secrets) SELECT * FROM orders",
					"SELECT 1",
					"DELETE FROM orders", "SELECT (", "SELECT * FROM orders WHERE id=?" }) {
				assertTrue(policy.validate(SqlUtil.parseGeneratedSql(sql, dialect), "product_db",
						Set.of("orders", "users"), "jdbc:h2:mem:test;DATABASE_TO_LOWER=true;MODE=MySQL").isPresent(), dialect + ": " + sql);
			}
		}
	}

	@Test
	void missingContextFailsClosed() {
		var parsed = SqlUtil.parseGeneratedSql("SELECT * FROM orders", "mysql");
		assertTrue(policy.validate(parsed, null, Set.of("orders")).isPresent());
		assertTrue(policy.validate(parsed, "product_db", Set.of()).isPresent());
		assertTrue(policy.validate(parsed, "product_db", null).isPresent());
		assertTrue(policy.validate(SqlUtil.parseGeneratedSql("SELECT * FROM orders", "postgresql"),
				"product_db", Set.of("orders")).isPresent());
	}
	@Test
	void h2IdentifierRules() {
		String url = "jdbc:h2:mem:test;DATABASE_TO_LOWER=true;MODE=MySQL";
		for (String sql : new String[] { "SELECT * FROM PRODUCT_DB.ORDERS", "SELECT * FROM product_db.orders",
				"SELECT * FROM `PRODUCT_DB`.`ORDERS`", "SELECT * FROM \"product_db\".\"orders\"" }) {
			assertTrue(policy.validate(SqlUtil.parseGeneratedSql(sql, "h2"), "product_db", Set.of("orders"), url).isEmpty(), sql);
		}
		for (String sql : new String[] { "SELECT * FROM product_db.\"ORDERS\"", "SELECT * FROM \"PRODUCT_DB\".orders",
				"SELECT * FROM OTHER.ORDERS", "SELECT * FROM product_db.SECRETS" }) {
			assertTrue(policy.validate(SqlUtil.parseGeneratedSql(sql, "h2"), "product_db", Set.of("orders"), url).isPresent(), sql);
		}
		assertTrue(policy.validate(SqlUtil.parseGeneratedSql("SELECT * FROM orders", "h2"), "product_db", Set.of("ORDERS"), url).isPresent());
		assertTrue(policy.validate(SqlUtil.parseGeneratedSql("SELECT * FROM ORDERS", "mysql"), "product_db", Set.of("orders")).isPresent());
		for (String unsupported : new String[] { "", "jdbc:h2:mem:test", url + ";CASE_INSENSITIVE_IDENTIFIERS=true", url + ";DATABASE_TO_LOWER=false" }) {
			assertTrue(policy.validate(SqlUtil.parseGeneratedSql("SELECT * FROM orders", "h2"), "product_db", Set.of("orders"), unsupported).isPresent());
		}
	}}
