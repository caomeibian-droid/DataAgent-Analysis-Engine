package com.alibaba.cloud.ai.dataagent.service.sql;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientConnectionException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.*;

class SqlFailureClassifierTest {

	@Test
	void classifiesRealH2MissingTableAndColumnWithoutLeakingRawMessages() throws Exception {
		String url = "jdbc:h2:mem:sql_failure_classifier;MODE=MySQL;DATABASE_TO_LOWER=TRUE";
		try (var connection = DriverManager.getConnection(url); var statement = connection.createStatement()) {
			statement.execute("CREATE TABLE orders(id INT)");
			assertThatThrownBy(() -> statement.executeQuery("SELECT id FROM absent_orders"))
					.isInstanceOfSatisfying(SQLException.class, error -> {
						var failure = SqlFailureClassifier.classify(error);
						assertThat(failure.category()).isEqualTo(SqlFailureClassifier.Category.TABLE_MISSING);
						assertThat(failure.safeFeedback()).doesNotContain("absent_orders");
					});
			assertThatThrownBy(() -> statement.executeQuery("SELECT secret_field FROM orders"))
					.isInstanceOfSatisfying(SQLException.class, error -> {
						var failure = SqlFailureClassifier.classify(error);
						assertThat(failure.category()).isEqualTo(SqlFailureClassifier.Category.COLUMN_MISSING);
						assertThat(failure.safeFeedback()).doesNotContain("secret_field");
					});
		}
	}

	@Test
	void coversVendorAndSqlStateFamilies() {
		assertThat(SqlFailureClassifier.classify(new SQLException("raw", "42000", 1142)).category())
				.isEqualTo(SqlFailureClassifier.Category.PERMISSION);
		assertThat(SqlFailureClassifier.classify(new SQLException("raw", "42000", 1052)).category())
				.isEqualTo(SqlFailureClassifier.Category.AMBIGUOUS_COLUMN);
		assertThat(SqlFailureClassifier.classify(new SQLException("raw", "42000", 1055)).category())
				.isEqualTo(SqlFailureClassifier.Category.GROUPING);
		assertThat(SqlFailureClassifier.classify(new SQLException("raw", "22018", 0)).category())
				.isEqualTo(SqlFailureClassifier.Category.TYPE_MISMATCH);
		assertThat(SqlFailureClassifier.classify(new SQLException("raw", "42000", 1064)).category())
				.isEqualTo(SqlFailureClassifier.Category.SYNTAX);
		assertThat(SqlFailureClassifier.classify(new SQLTimeoutException("raw")).transientFailure()).isTrue();
		assertThat(SqlFailureClassifier.classify(new SQLTransientConnectionException("raw")).transientFailure())
				.isTrue();
		assertThat(SqlFailureClassifier.classify(new IllegalStateException("jdbc:mysql://secret"))
					.safeFeedback()).doesNotContain("secret");
	}
}
