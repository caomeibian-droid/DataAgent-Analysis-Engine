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
package com.alibaba.cloud.ai.dataagent.util;

import com.alibaba.druid.DbType;
import com.alibaba.druid.sql.SQLUtils;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class SqlUtilSafetyValidationTest {

	@Test
	void normalSelectPasses() {
		assertTrue(SqlUtil.findGeneratedSqlValidationError("SELECT id FROM orders", "mysql").isEmpty());
	}

	@Test
	void deleteIsRejected() {
		assertRejected("DELETE FROM orders WHERE id = 1");
	}

	@Test
	void updateIsRejected() {
		assertRejected("UPDATE orders SET status = 'completed' WHERE id = 1");
	}

	@Test
	void insertIsRejected() {
		assertRejected("INSERT INTO orders (id) VALUES (1)");
	}

	@Test
	void unparseableSqlIsRejected() {
		String sql = "SELECT (";
		assertThrows(RuntimeException.class, () -> SQLUtils.parseStatements(sql, DbType.mysql));
		assertRejected(sql);
	}

	@Test
	void emptySqlIsRejected() {
		assertRejected("");
	}

	@Test
	void blankSqlIsRejected() {
		assertRejected("   \n\t");
	}

	@Test
	void multipleStatementsAreRejected() {
		assertRejected("SELECT 1; SELECT 2;");
	}

	@Test
	void unboundPlaceholderIsRejected() {
		assertRejected("SELECT id FROM orders WHERE id = ?");
	}

	@Test
	void questionMarkInsideLiteralPasses() {
		assertTrue(SqlUtil.findGeneratedSqlValidationError("SELECT '?' AS marker", "mysql").isEmpty());
	}

	private void assertRejected(String sql) {
		var error = assertDoesNotThrow(() -> SqlUtil.findGeneratedSqlValidationError(sql, "mysql"));
		assertTrue(error.isPresent(), () -> "Expected rejection, but SQL was accepted: " + sql);
		assertFalse(error.orElseThrow().isBlank(), "Rejection must include a reason");
	}

}
