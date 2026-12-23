package com.alibaba.cloud.ai.dataagent.service.schema;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.ai.document.Document;
import com.fasterxml.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;

class StructuredForeignKeyReaderTest {

	@Test
	void h2MetadataPreservesCompositeAndParallelConstraints() throws Exception {
		try (Connection connection = DriverManager.getConnection("jdbc:h2:mem:fk_reader;DB_CLOSE_DELAY=-1")) {
			try (Statement statement = connection.createStatement()) {
				statement.execute("CREATE TABLE parent (tenant_id INT, id INT, PRIMARY KEY (tenant_id,id), UNIQUE(id))");
				statement.execute("CREATE TABLE child (tenant_id INT, parent_id INT, alternate_id INT,"
						+ " CONSTRAINT fk_composite FOREIGN KEY (tenant_id,parent_id) REFERENCES parent(tenant_id,id),"
						+ " CONSTRAINT fk_alternate FOREIGN KEY (alternate_id) REFERENCES parent(id))");
			}
			List<Map<String, Object>> constraints = StructuredForeignKeyReader.read(connection, connection.getCatalog(),
					"PUBLIC", List.of("CHILD"));
			assertThat(constraints).hasSize(2);
			assertThat(constraints.stream().filter(item -> "FK_COMPOSITE".equals(item.get("name"))).findFirst())
				.isPresent();
			Map<String, Object> composite = constraints.stream()
				.filter(item -> "FK_COMPOSITE".equals(item.get("name"))).findFirst().orElseThrow();
			assertThat((List<?>) composite.get("columns")).hasSize(2);
			Document child = new Document("child", new java.util.HashMap<>(Map.of("name", "child",
					"foreignKeyConstraints", constraints)));
			Map<?, ?> restored = new ObjectMapper().readValue(
					new ObjectMapper().writeValueAsString(child.getMetadata()), Map.class);
			child = new Document("child", new java.util.HashMap<>((Map<String, Object>) restored));
			Document parent = new Document("parent", Map.of("name", "parent"));
			var graph = SchemaGraphExpander.expand(List.of(child, parent), List.of(child, parent),
					java.util.Set.of("child", "parent"), new SchemaGraphExpander.Limits(2, 4, 20, 2, 1000));
			assertThat(graph.paths()).hasSize(2);
			assertThat(graph.paths().stream().map(path -> path.edges().get(0).fromColumns().size())).contains(1, 2);
		}
	}
}
