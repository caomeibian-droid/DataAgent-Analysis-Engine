package com.alibaba.cloud.ai.dataagent.service.sql;

import com.alibaba.cloud.ai.dataagent.dto.prompt.QueryEnhanceOutputDTO;
import com.alibaba.cloud.ai.dataagent.entity.AgentDatasource;
import com.alibaba.cloud.ai.dataagent.service.datasource.AgentDatasourceService;
import com.alibaba.cloud.ai.dataagent.service.schema.SchemaService;
import com.alibaba.cloud.ai.graph.OverAllState;
import com.alibaba.cloud.ai.graph.state.strategy.ReplaceStrategy;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.ai.document.Document;
import org.springframework.test.util.ReflectionTestUtils;

import static com.alibaba.cloud.ai.dataagent.constant.Constant.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class SqlFeedbackSchemaEnricherTest {

	private Document table(String name) {
		return new Document(name, Map.of("name", name));
	}

	private Document table(String name, String foreignKey) {
		return new Document(name, Map.of("name", name, "foreignKey", foreignKey));
	}

	private OverAllState state(String category) {
		OverAllState state = new OverAllState();
		for (String key : List.of(AGENT_ID, SQL_REPAIR_LAST_CATEGORY, QUERY_ENHANCE_NODE_OUTPUT,
				TABLE_DOCUMENTS_FOR_SCHEMA_OUTPUT, COLUMN_DOCUMENTS__FOR_SCHEMA_OUTPUT,
				SQL_GENERATE_OUTPUT, DB_DIALECT_TYPE)) {
			state.registerKeyAndStrategy(key, new ReplaceStrategy());
		}
		QueryEnhanceOutputDTO query = new QueryEnhanceOutputDTO();
		query.setCanonicalQuery("查询用户购买的商品");
		state.updateState(Map.of(AGENT_ID, "1", SQL_REPAIR_LAST_CATEGORY, category,
				QUERY_ENHANCE_NODE_OUTPUT, query, TABLE_DOCUMENTS_FOR_SCHEMA_OUTPUT, List.of(table("users")),
				COLUMN_DOCUMENTS__FOR_SCHEMA_OUTPUT, List.of(), SQL_GENERATE_OUTPUT,
				"SELECT users.id FROM users", DB_DIALECT_TYPE, "h2"));
		return state;
	}

	@Test
	void missingTableRecallReusesGraphAndOnlyAuthorizedDocuments() {
		SchemaService schema = mock(SchemaService.class);
		AgentDatasourceService sources = mock(AgentDatasourceService.class);
		AgentDatasource active = new AgentDatasource();
		active.setDatasourceId(3);
		active.setSelectTables(List.of("users", "orders", "order_items", "products"));
		when(sources.getCurrentAgentDatasource(1L)).thenReturn(active);
		when(schema.getTableDocuments(eq(3), anyList())).thenReturn(List.of(
				table("users"), table("orders", "orders.user_id=users.id"),
				table("order_items", "order_items.order_id=orders.id、order_items.product_id=products.id"),
				table("products")));
		when(schema.getTableDocumentsByDatasource(3, "查询用户购买的商品"))
				.thenReturn(List.of(table("products"), table("secret")));
		when(schema.getColumnDocumentsByTableName(eq(3), anyList())).thenReturn(List.of());
		SqlFeedbackSchemaEnricher enricher = new SqlFeedbackSchemaEnricher(schema, sources);
		ReflectionTestUtils.setField(enricher, "maxCharacters", 12000);
		ReflectionTestUtils.setField(enricher, "enableSchemaGraph", true);
		assertThat(enricher.enrich(state("TABLE_MISSING"))).isPresent();
		org.mockito.ArgumentCaptor<List<Document>> captured = org.mockito.ArgumentCaptor.forClass(List.class);
		verify(schema).buildSchemaFromDocuments(eq("1"), anyList(), captured.capture(), any());
		@SuppressWarnings("unchecked")
		var tables = captured.getValue();
		assertThat(tables).extracting(doc -> doc.getMetadata().get("name"))
				.contains("users", "orders", "order_items", "products").doesNotContain("secret");
	}

	@Test
	void unrelatedErrorDoesNotRecall() {
		SchemaService schema = mock(SchemaService.class);
		AgentDatasourceService sources = mock(AgentDatasourceService.class);
		assertThat(new SqlFeedbackSchemaEnricher(schema, sources).enrich(state("SYNTAX"))).isEmpty();
		verifyNoInteractions(schema, sources);
	}

	@Test
	void missingAuthorizationDoesNotSearchOrBuildContext() {
		SchemaService schema = mock(SchemaService.class);
		AgentDatasourceService sources = mock(AgentDatasourceService.class);
		AgentDatasource active = new AgentDatasource();
		active.setDatasourceId(3);
		active.setSelectTables(List.of());
		when(sources.getCurrentAgentDatasource(1L)).thenReturn(active);
		assertThat(new SqlFeedbackSchemaEnricher(schema, sources).enrich(state("COLUMN_MISSING"))).isEmpty();
		verifyNoInteractions(schema);
	}

	@Test
	void inventedTableDoesNotTriggerVectorRecall() {
		SchemaService schema = mock(SchemaService.class);
		AgentDatasourceService sources = mock(AgentDatasourceService.class);
		AgentDatasource active = new AgentDatasource();
		active.setDatasourceId(3);
		active.setSelectTables(List.of("users", "orders"));
		when(sources.getCurrentAgentDatasource(1L)).thenReturn(active);
		when(schema.getTableDocuments(eq(3), anyList())).thenReturn(List.of(table("users"), table("orders")));
		OverAllState state = state("TABLE_MISSING");
		state.updateState(Map.of(SQL_GENERATE_OUTPUT, "SELECT id FROM invented_sales"));
		assertThat(new SqlFeedbackSchemaEnricher(schema, sources).enrich(state)).isEmpty();
		verify(schema, never()).getTableDocumentsByDatasource(anyInt(), anyString());
	}

	@Test
	void knownButOmittedColumnRestoresAuthorizedContextWithoutVectorSearch() {
		SchemaService schema = mock(SchemaService.class);
		AgentDatasourceService sources = mock(AgentDatasourceService.class);
		AgentDatasource active = new AgentDatasource();
		active.setDatasourceId(3);
		active.setSelectTables(List.of("users"));
		when(sources.getCurrentAgentDatasource(1L)).thenReturn(active);
		when(schema.getTableDocuments(eq(3), anyList())).thenReturn(List.of(table("users")));
		Document column = new Document("users.id", Map.of("name", "id", "tableName", "users"));
		when(schema.getColumnDocumentsByTableName(eq(3), anyList())).thenReturn(List.of(column));
		OverAllState state = state("COLUMN_MISSING");
		assertThat(new SqlFeedbackSchemaEnricher(schema, sources).enrich(state)).isPresent();
		verify(schema, never()).getTableDocumentsByDatasource(anyInt(), anyString());
		verify(schema).buildSchemaFromDocuments(eq("1"), eq(List.of(column)), anyList(), any());
	}
}
