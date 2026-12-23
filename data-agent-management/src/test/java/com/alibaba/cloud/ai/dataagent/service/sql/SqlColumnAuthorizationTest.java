package com.alibaba.cloud.ai.dataagent.service.sql;

import com.alibaba.cloud.ai.dataagent.util.SqlUtil;
import org.junit.jupiter.api.Test;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class SqlColumnAuthorizationTest {
	private static final String H2 = "jdbc:h2:mem:column_policy;MODE=MySQL;DATABASE_TO_LOWER=TRUE;DATABASE_TO_UPPER=FALSE";
	private final SqlSafetyPolicy policy = new SqlSafetyPolicy();
	private final ColumnAccessScope allowed = new ColumnAccessScope(true,
			Map.of("orders", Set.of("id", "user_id", "amount"), "users", Set.of("id", "city")));

	private boolean accepted(String sql, ColumnAccessScope scope) {
		return policy.validate(SqlUtil.parseGeneratedSql(sql, "h2"), "product_db",
				Set.of("orders", "users"), H2, scope).isEmpty();
	}

	@Test void legalColumnAndAggregateAliasPass() {
		assertThat(accepted("SELECT o.id, SUM(o.amount) AS sales FROM product_db.orders o GROUP BY o.id HAVING SUM(o.amount)>0 ORDER BY sales", allowed)).isTrue();
	}
	@Test void unauthorizedSelectAndWhereAreRejected() {
		assertThat(accepted("SELECT secret FROM orders", allowed)).isFalse();
		assertThat(accepted("SELECT id FROM orders WHERE secret=1", allowed)).isFalse();
	}
	@Test void joinAliasAndSameNamedColumnsResolveToPhysicalTables() {
		assertThat(accepted("SELECT o.id,u.id FROM orders o JOIN users u ON o.user_id=u.id", allowed)).isTrue();
		assertThat(accepted("SELECT o.id,u.id FROM orders o JOIN users u ON o.secret=u.id", allowed)).isFalse();
		assertThat(accepted("SELECT id FROM orders o JOIN users u ON o.user_id=u.id", allowed)).isFalse();
	}
	@Test void wildcardIsRejectedForPartialAuthorization() {
		assertThat(accepted("SELECT * FROM orders", allowed)).isFalse();
		assertThat(accepted("SELECT COUNT(*) AS n FROM orders", allowed)).isFalse();
	}
	@Test void subqueryAndUnionUseEachPhysicalSource() {
		assertThat(accepted("SELECT o.id FROM orders o WHERE o.user_id IN (SELECT u.id FROM users u WHERE u.city='上海')", allowed)).isTrue();
		assertThat(accepted("SELECT o.id FROM orders o UNION ALL SELECT u.id FROM users u", allowed)).isTrue();
		assertThat(accepted("SELECT o.id FROM orders o UNION ALL SELECT u.secret FROM users u", allowed)).isFalse();
	}
	@Test void cteAndQuotedIdentifiersFailClosed() {
		assertThat(accepted("WITH x AS (SELECT id FROM orders) SELECT id FROM x", allowed)).isFalse();
		assertThat(accepted("SELECT \"id\" FROM orders", allowed)).isFalse();
	}
	@Test void disabledAndEnabledEmptyHaveDifferentSemantics() {
		assertThat(accepted("SELECT secret FROM orders", ColumnAccessScope.disabled())).isTrue();
		assertThat(accepted("SELECT id FROM orders", new ColumnAccessScope(true, Map.of()))).isFalse();
	}
	@Test void authorizedQueryExecutesAgainstIsolatedH2() throws Exception {
		try (var connection = java.sql.DriverManager.getConnection(H2)) {
			try (var statement = connection.createStatement()) {
				statement.execute("CREATE SCHEMA IF NOT EXISTS product_db");
				statement.execute("CREATE TABLE IF NOT EXISTS product_db.orders(id INT, amount DECIMAL(10,2), secret VARCHAR(20))");
				statement.execute("DELETE FROM product_db.orders");
				statement.execute("INSERT INTO product_db.orders VALUES (1, 12.50, 'private')");
				String legal = "SELECT id, amount FROM product_db.orders";
				assertThat(accepted(legal, allowed)).isTrue();
				try (var rows = statement.executeQuery(legal)) {
					assertThat(rows.next()).isTrue();
					assertThat(rows.getBigDecimal("amount")).isEqualByComparingTo("12.50");
				}
				assertThat(accepted("SELECT secret FROM product_db.orders", allowed)).isFalse();
			}
		}
	}
}
