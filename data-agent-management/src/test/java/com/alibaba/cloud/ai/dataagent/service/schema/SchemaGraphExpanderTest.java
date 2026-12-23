package com.alibaba.cloud.ai.dataagent.service.schema;

import org.junit.jupiter.api.Test;
import org.springframework.ai.document.Document;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;

class SchemaGraphExpanderTest {

	private static final SchemaGraphExpander.Limits DEFAULT = new SchemaGraphExpander.Limits(5, 8, 200, 6, 10000);

	private static Document table(String name, String fk) {
		return new Document(name, Map.of("name", name, "foreignKey", fk));
	}

	private static final List<Document> CHAIN = List.of(table("users", ""),
			table("orders", "orders.user_id=users.id"),
			table("order_items", "order_items.order_id=orders.id"),
			table("skus", "skus.id=order_items.sku_id、skus.product_id=products.id"),
			table("products", ""));

	private static SchemaGraphExpander.Result run(List<Document> corpus, List<Document> recalled,
			Set<String> authorized, SchemaGraphExpander.Limits limits) {
		return SchemaGraphExpander.expand(corpus, recalled, authorized, limits);
	}

	private static List<String> names(SchemaGraphExpander.Result result) {
		return result.tables().stream().map(doc -> String.valueOf(doc.getMetadata().get("name"))).toList();
	}

	@Test void singleTableDoesNotExpand() {
		assertThat(run(CHAIN, List.of(CHAIN.get(0)), Set.of("users", "orders"), DEFAULT).reason())
			.isEqualTo("NO_EXPANSION_NEEDED");
	}

	@Test void directRelationDoesNotAddTables() {
		var result = run(CHAIN, CHAIN.subList(0, 2), Set.of("users", "orders"), DEFAULT);
		assertThat(names(result)).containsExactly("users", "orders");
		assertThat(result.paths()).hasSize(1);
	}

	@Test void fourHopPathAddsThreeIntermediateTables() {
		var result = run(CHAIN, List.of(CHAIN.get(0), CHAIN.get(4)),
			Set.of("users", "orders", "order_items", "skus", "products"), DEFAULT);
		assertThat(names(result)).containsExactly("users", "products", "orders", "order_items", "skus");
		assertThat(result.paths().get(0).edges()).hasSize(4);
	}

	@Test void ambiguousShortFavoritePathIsNotChosenForPurchase() {
		List<Document> docs = new ArrayList<>(CHAIN);
		docs.add(table("favorites", "favorites.user_id=users.id、favorites.product_id=products.id"));
		var result = run(docs, List.of(CHAIN.get(0), CHAIN.get(4)),
			Set.of("users", "orders", "order_items", "skus", "products", "favorites"), DEFAULT);
		assertThat(result.reason()).isEqualTo("AMBIGUOUS_PATH");
		assertThat(result.paths()).hasSizeGreaterThan(1);
		assertThat(names(result)).contains("users", "products", "favorites", "orders", "order_items", "skus");
	}

	@Test void cycleDoesNotRepeatTables() {
		List<Document> docs = List.of(table("a", "a.b_id=b.id"), table("b", "b.c_id=c.id"),
			table("c", "c.a_id=a.id"));
		var result = run(docs, List.of(docs.get(0), docs.get(2)), Set.of("a", "b", "c"), DEFAULT);
		assertThat(result.paths()).allSatisfy(path -> assertThat(path.tables()).doesNotHaveDuplicates());
	}

	@Test void disconnectedReturnsClearReason() {
		var result = run(List.of(table("a", ""), table("b", "")), List.of(table("a", ""), table("b", "")),
			Set.of("a", "b"), DEFAULT);
		assertThat(result.reason()).isEqualTo("DISCONNECTED");
	}

	@Test void unauthorizedIntermediateTableCannotBeTraversed() {
		var result = run(CHAIN, List.of(CHAIN.get(0), CHAIN.get(4)), Set.of("users", "products"), DEFAULT);
		assertThat(result.reason()).isEqualTo("DISCONNECTED");
	}

	@Test void multipleTargetsShareIntermediateTable() {
		List<Document> docs = List.of(table("users", ""), table("orders", "orders.user_id=users.id"),
			table("payments", "payments.order_id=orders.id"), table("shipments", "shipments.order_id=orders.id"));
		var result = run(docs, List.of(docs.get(0), docs.get(2), docs.get(3)),
			Set.of("users", "orders", "payments", "shipments"), DEFAULT);
		assertThat(names(result)).containsOnlyOnce("orders");
	}

	@Test void compositeColumnsRemainInOneEdge() {
		Document child = table("child", "");
		child.getMetadata().put("foreignKeyConstraints", List.of(Map.of("fromTable", "child", "toTable", "parent",
			"name", "fk_child_parent", "columns", List.of(Map.of("from", "tenant_id", "to", "tenant_id", "position", 1),
				Map.of("from", "parent_id", "to", "id", "position", 2)))));
		List<Document> docs = List.of(table("parent", ""), child);
		var result = run(docs, docs, Set.of("parent", "child"), DEFAULT);
		assertThat(result.paths().get(0).edges().get(0).fromColumns()).containsExactly("tenant_id", "parent_id");
	}

	@Test void legacyAmbiguousPairsAreNotTraversed() {
		List<Document> docs = List.of(table("parent", ""),
			table("child", "child.first_id=parent.id、child.second_id=parent.id"));
		var result = run(docs, docs, Set.of("parent", "child"), DEFAULT);
		assertThat(result.paths()).isEmpty();
		assertThat(result.reason()).isEqualTo("DISCONNECTED");
	}

	@Test void selfReferencingForeignKeyIsStoredOnceWithoutCycleExpansion() {
		Document employee = table("employees", "employees.manager_id=employees.id");
		var prepared = SchemaGraphExpander.prepare(List.of(employee), Set.of("employees"));
		assertThat(prepared.adjacency().get("employees")).hasSize(1);
		assertThat(run(List.of(employee), List.of(employee), Set.of("employees"), DEFAULT).reason())
			.isEqualTo("NO_EXPANSION_NEEDED");
	}

	@Test void rebuildingAfterMetadataChangeUsesNewRelation() {
		Document a = table("a", "");
		Document b = table("b", "");
		Document linkedB = table("b", "b.a_id=a.id");
		var before = run(List.of(a, b), List.of(a, b), Set.of("a", "b"), DEFAULT);
		var after = run(List.of(a, linkedB), List.of(a, linkedB), Set.of("a", "b"), DEFAULT);
		assertThat(before.reason()).isEqualTo("DISCONNECTED");
		assertThat(after.paths()).hasSize(1);
	}

	@Test void budgetRejectsIncompletePath() {
		var result = run(CHAIN, List.of(CHAIN.get(0), CHAIN.get(4)),
			Set.of("users", "orders", "order_items", "skus", "products"),
			new SchemaGraphExpander.Limits(5, 8, 200, 2, 10000));
		assertThat(result.reason()).isEqualTo("BUDGET_EXCEEDED");
		assertThat(names(result)).containsExactly("users", "products");
	}

	@Test void hopLimitPreventsFourHopPath() {
		var result = run(CHAIN, List.of(CHAIN.get(0), CHAIN.get(4)),
			Set.of("users", "orders", "order_items", "skus", "products"),
			new SchemaGraphExpander.Limits(3, 8, 200, 6, 10000));
		assertThat(result.reason()).isEqualTo("DISCONNECTED");
	}

	@Test void exploredLimitStopsHighDegreeGraph() {
		var result = run(CHAIN, List.of(CHAIN.get(0), CHAIN.get(4)),
			Set.of("users", "orders", "order_items", "skus", "products"),
			new SchemaGraphExpander.Limits(5, 8, 1, 6, 10000));
		assertThat(result.reason()).isEqualTo("SEARCH_LIMIT");
	}

	@Test void missingAuthorizationFailsClosed() {
		assertThat(run(CHAIN, List.of(CHAIN.get(0), CHAIN.get(4)), Set.of(), DEFAULT).reason())
			.isEqualTo("MISSING_AUTHORIZATION");
	}

	@Test void parallelCallsDoNotShareGraphState() throws Exception {
		var executor = Executors.newFixedThreadPool(4);
		try {
			Callable<String> allowed = () -> run(CHAIN, List.of(CHAIN.get(0), CHAIN.get(4)),
				Set.of("users", "orders", "order_items", "skus", "products"), DEFAULT).reason();
			Callable<String> denied = () -> run(CHAIN, List.of(CHAIN.get(0), CHAIN.get(4)),
				Set.of("users", "products"), DEFAULT).reason();
			var results = executor.invokeAll(List.of(allowed, denied, allowed, denied));
			assertThat(results.get(0).get()).isEqualTo("EXPANDED");
			assertThat(results.get(1).get()).isEqualTo("DISCONNECTED");
		}
		finally {
			executor.shutdownNow();
		}
	}
}
