package com.alibaba.cloud.ai.dataagent.service.sql;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.*;

class SqlRepairFingerprintTest {

	@Test
	void ignoresFormattingButKeepsBusinessFiltersAndScopeDistinct() {
		var first = SqlRepairFingerprint.of("select count(*) from orders where yr = 2025", "mysql", "ds1", "orders");
		var reformatted = SqlRepairFingerprint.of("SELECT COUNT(*)\nFROM orders WHERE yr=2025;", "mysql", "ds1", "orders");
		var changedYear = SqlRepairFingerprint.of("SELECT COUNT(*) FROM orders WHERE yr=2026", "mysql", "ds1", "orders");
		assertThat(first).isPresent().isEqualTo(reformatted);
		assertThat(changedYear).isPresent().isNotEqualTo(first);
		assertThat(SqlRepairFingerprint.of("select count(*) from orders where yr=2025", "mysql", "ds2", "orders"))
				.isNotEqualTo(first);
		assertThat(SqlRepairFingerprint.of("select count(*) from orders where yr=2025", "h2", "ds1", "orders"))
				.isNotEqualTo(first);
	}
}
