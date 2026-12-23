package com.alibaba.cloud.ai.dataagent.service.sql;

import com.alibaba.cloud.ai.dataagent.dto.schema.ColumnDTO;
import com.alibaba.cloud.ai.dataagent.dto.schema.SchemaDTO;
import com.alibaba.cloud.ai.dataagent.dto.schema.TableDTO;
import com.alibaba.cloud.ai.dataagent.service.schema.SchemaGraphExpander;
import org.junit.jupiter.api.Test;
import org.springframework.ai.document.Document;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class ColumnAccessScopeTest {
	@Test
	void forbiddenJoinFieldIsRemovedBeforeGraphAndModelContext() {
		var scope = new ColumnAccessScope(true, Map.of("orders", Set.of("id"), "users", Set.of("id")));
		var users = new Document("private user description", Map.of("name", "users"));
		var orders = new Document("private order description", Map.of("name", "orders", "foreignKey",
				"orders.user_id=users.id"));
		var filtered = scope.filterTables(List.of(orders, users));
		assertThat(filtered.get(0).getText()).isEqualTo("orders");
		assertThat(filtered.get(0).getMetadata().get("foreignKey")).isEqualTo("");
		var graph = SchemaGraphExpander.expand(filtered, filtered, Set.of("orders", "users"),
				new SchemaGraphExpander.Limits(4, 4, 100, 5, 5000));
		assertThat(graph.paths()).isEmpty();
		ColumnDTO id = new ColumnDTO(); id.setName("id");
		ColumnDTO secret = new ColumnDTO(); secret.setName("secret");
		TableDTO table = new TableDTO(); table.setName("orders"); table.setColumn(List.of(id, secret));
		SchemaDTO schema = new SchemaDTO(); schema.setTable(List.of(table));
		var safe = scope.filteredCopy(schema);
		assertThat(safe.getTable().get(0).getColumn()).extracting(ColumnDTO::getName).containsExactly("id");
		assertThat(schema.getTable().get(0).getColumn()).hasSize(2);
	}

	@Test
	void explicitEmptyGrantAndAuthorizationHashMarker() {
		var scope = new ColumnAccessScope(true, Map.of());
		var document = new Document("secret", Map.of("tableName", "orders", "name", "secret"));
		assertThat(scope.filterColumns(List.of(document))).isEmpty();
		assertThat(scope.authorizationTokens(Set.of("orders"))).contains("@column-policy-enabled");
		assertThat(ColumnAccessScope.disabled().authorizationTokens(Set.of("orders")))
				.doesNotContain("@column-policy-enabled");
	}
}
