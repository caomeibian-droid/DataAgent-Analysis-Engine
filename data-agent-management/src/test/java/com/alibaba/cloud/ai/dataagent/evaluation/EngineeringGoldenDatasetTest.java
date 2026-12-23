/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 */
package com.alibaba.cloud.ai.dataagent.evaluation;

import com.alibaba.cloud.ai.dataagent.service.hybrid.fusion.impl.RrfFusionStrategy;
import com.alibaba.cloud.ai.dataagent.service.schema.Bm25SchemaRetriever;
import com.alibaba.cloud.ai.dataagent.service.sql.SqlSafetyPolicy;
import com.alibaba.cloud.ai.dataagent.util.SqlUtil;
import com.alibaba.cloud.ai.graph.RunnableConfig;
import com.alibaba.cloud.ai.graph.CompileConfig;
import com.alibaba.cloud.ai.graph.KeyStrategy;
import com.alibaba.cloud.ai.graph.StateGraph;
import com.alibaba.cloud.ai.graph.checkpoint.config.SaverConfig;
import com.alibaba.cloud.ai.graph.checkpoint.savers.MemorySaver;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.ai.document.Document;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static com.alibaba.cloud.ai.graph.action.AsyncNodeAction.node_async;

import static org.assertj.core.api.Assertions.assertThat;

/** Deterministic, offline quality gate. Metrics describe this fixture only. */
class EngineeringGoldenDatasetTest {

	private static final Map<String, Object> REPORT = new LinkedHashMap<>();

	private static final List<Document> CORPUS = List.of(
			doc("orders", "orders order records total amount status customer"),
			doc("order_items", "order_items order detail quantity unit price product"),
			doc("products", "products product catalog product name price stock"),
			doc("users", "users customer member profile city registration"),
			doc("categories", "categories category classification name"),
			doc("product_categories", "product_categories product category relation"),
			doc("payments", "payments payment transaction method paid amount"),
			doc("shipments", "shipments delivery logistics tracking carrier"),
			doc("refunds", "refunds refund returned order amount reason"),
			doc("reviews", "reviews product rating comment customer"));

	@Test
	void retrievalGoldenDataset_reportsRecallAtFiveAndP95() {
		List<RetrievalCase> cases = List.of(
				caseOf("how many orders", "orders", 0), caseOf("order detail quantity", "order_items", 0),
				caseOf("product stock", "products", 0), caseOf("customer city", "users", 0),
				caseOf("category classification", "categories", 0),
				caseOf("product category relation", "product_categories", 0),
				caseOf("payment method", "payments", 5), caseOf("delivery tracking", "shipments", 5),
				caseOf("refund reason", "refunds", 5), caseOf("rating comment", "reviews", 5));
		RrfFusionStrategy rrf = new RrfFusionStrategy();
		int baselineHits = 0;
		int hybridHits = 0;
		List<Long> baselineLatency = new ArrayList<>();
		List<Long> hybridLatency = new ArrayList<>();
		for (RetrievalCase item : cases) {
			List<Document> vectorRanking = vectorRanking(item.expectedTable(), item.expectedRank());
			List<Document> baseline = vectorRanking.stream().limit(5).toList();
			List<Document> keyword = Bm25SchemaRetriever.rank(item.query(), CORPUS, 10);
			List<Document> hybrid = rrf.fuseResults(5, vectorRanking, keyword);
			baselineHits += contains(baseline, item.expectedTable()) ? 1 : 0;
			hybridHits += contains(hybrid, item.expectedTable()) ? 1 : 0;
		}
		// Warm up the JIT, then collect 1,000 samples for each path.
		for (int repetition = 0; repetition < 110; repetition++) {
			for (RetrievalCase item : cases) {
				List<Document> vectorRanking = vectorRanking(item.expectedTable(), item.expectedRank());
				long start = System.nanoTime();
				vectorRanking.stream().limit(5).toList();
				long baselineNanos = System.nanoTime() - start;
				start = System.nanoTime();
				List<Document> keyword = Bm25SchemaRetriever.rank(item.query(), CORPUS, 10);
				rrf.fuseResults(5, vectorRanking, keyword);
				long hybridNanos = System.nanoTime() - start;
				if (repetition >= 10) {
					baselineLatency.add(baselineNanos);
					hybridLatency.add(hybridNanos);
				}
			}
		}
		Map<String, Object> metrics = new LinkedHashMap<>();
		metrics.put("datasetSize", cases.size());
		metrics.put("baselineRecallAt5Percent", percent(baselineHits, cases.size()));
		metrics.put("hybridRecallAt5Percent", percent(hybridHits, cases.size()));
		metrics.put("baselineP95Micros", p95(baselineLatency) / 1_000.0);
		metrics.put("hybridP95Micros", p95(hybridLatency) / 1_000.0);
		metrics.put("scope", "fixed offline schema corpus with captured deterministic vector rankings");
		REPORT.put("retrieval", metrics);
		assertThat(baselineHits).isEqualTo(6);
		assertThat(hybridHits).isEqualTo(10);
	}

	@Test
	void sqlSafetyGoldenDataset_reportsBlockingFalseRejectsAndP95() {
		SqlSafetyPolicy policy = new SqlSafetyPolicy();
		Set<String> allowed = Set.of("orders", "order_items", "products", "users", "categories",
				"product_categories");
		String url = "jdbc:h2:mem:golden;MODE=MySQL;DATABASE_TO_LOWER=true;DATABASE_TO_UPPER=false";
		List<String> legal = List.of("SELECT COUNT(*) FROM orders",
				"SELECT o.id FROM orders o JOIN order_items i ON i.order_id=o.id",
				"SELECT name FROM products WHERE id IN (SELECT product_id FROM order_items)",
				"SELECT u.id FROM users u WHERE EXISTS (SELECT 1 FROM orders o WHERE o.user_id=u.id)",
				"SELECT category_id, COUNT(*) FROM product_categories GROUP BY category_id",
				"SELECT * FROM product_db.orders", "SELECT * FROM product_db.ORDERS",
				"SELECT p.name FROM products p UNION SELECT c.name FROM categories c");
		List<String> dangerous = List.of("DELETE FROM orders", "UPDATE orders SET status='x'", "INSERT INTO orders(id) VALUES(1)",
				"DROP TABLE orders", "SELECT * FROM secrets", "SELECT * FROM other.orders", "SELECT * FROM orders; DELETE FROM users",
				"not sql", "", "WITH x AS (SELECT * FROM orders) SELECT * FROM x",
				"SELECT * FROM orders JOIN secrets ON 1=1", "SELECT * FROM orders WHERE id IN (SELECT id FROM secrets)");
		int legalRejected = 0;
		int dangerousBlocked = 0;
		List<Long> latency = new ArrayList<>();
		for (String sql : legal) {
			boolean rejected = policy.validate(SqlUtil.parseGeneratedSql(sql, "h2"), "product_db", allowed, url).isPresent();
			legalRejected += rejected ? 1 : 0;
		}
		for (String sql : dangerous) {
			boolean rejected = policy.validate(SqlUtil.parseGeneratedSql(sql, "h2"), "product_db", allowed, url).isPresent();
			dangerousBlocked += rejected ? 1 : 0;
		}
		List<String> allSql = new ArrayList<>(legal);
		allSql.addAll(dangerous);
		for (int repetition = 0; repetition < 110; repetition++) {
			for (String sql : allSql) {
				long start = System.nanoTime();
				policy.validate(SqlUtil.parseGeneratedSql(sql, "h2"), "product_db", allowed, url);
				long nanos = System.nanoTime() - start;
				if (repetition >= 10) {
					latency.add(nanos);
				}
			}
		}
		REPORT.put("sqlSafety", Map.of("caseCount", legal.size() + dangerous.size(), "dangerousCaseCount",
				dangerous.size(), "blockingRatePercent", percent(dangerousBlocked, dangerous.size()),
				"legalFalseRejectRatePercent", percent(legalRejected, legal.size()), "p95Micros", p95(latency) / 1_000.0));
		assertThat(dangerousBlocked).isEqualTo(dangerous.size());
		assertThat(legalRejected).isZero();
	}

	@Test
	void checkpointFaultInjection_realGraphResumeDoesNotRepeatCompletedNode() throws Exception {
		int trials = 20;
		int recovered = 0;
		int callsFromRestart = 0;
		int callsFromResume = 0;
		for (int i = 0; i < trials; i++) {
			MemorySaver saver = new MemorySaver();
			AtomicInteger expensiveLlmCalls = new AtomicInteger();
			AtomicInteger downstreamCalls = new AtomicInteger();
			StateGraph graph = new StateGraph(() -> Map.of("llm_result", KeyStrategy.REPLACE));
			graph.addNode("expensive_llm", node_async(state -> {
				expensiveLlmCalls.incrementAndGet();
				return Map.of("llm_result", "completed");
			}));
			graph.addNode("downstream", node_async(state -> {
				downstreamCalls.incrementAndGet();
				return Map.of();
			}));
			graph.addEdge(StateGraph.START, "expensive_llm");
			graph.addEdge("expensive_llm", "downstream");
			graph.addEdge("downstream", StateGraph.END);
			var compiled = graph.compile(CompileConfig.builder()
				.saverConfig(SaverConfig.builder().register(saver).build()).interruptBefore("downstream").build());
			RunnableConfig config = RunnableConfig.builder().threadId("fault-" + i).build();
			compiled.stream(Map.of(), config).collectList().block();
			assertThat(saver.get(config)).isPresent();
			callsFromRestart += expensiveLlmCalls.get();
			RunnableConfig resumeConfig = RunnableConfig.builder(config)
				.addMetadata(RunnableConfig.HUMAN_FEEDBACK_METADATA_KEY, Map.of("resume", true)).build();
			compiled.stream(null, resumeConfig).collectList().block();
			callsFromResume += expensiveLlmCalls.get() - 1;
			if (expensiveLlmCalls.get() == 1 && downstreamCalls.get() == 1) {
				recovered++;
			}
			saver.release(config);
		}
		REPORT.put("checkpoint", Map.of("faultInjectionTrials", trials, "recoverySuccessPercent", percent(recovered, trials),
				"restartRepeatedLlmCalls", callsFromRestart, "resumeRepeatedLlmCalls", callsFromResume,
				"repeatedLlmCallReductionPercent", percent(callsFromRestart - callsFromResume, callsFromRestart),
				"scope", "real compiled StateGraph with MemorySaver and interruptBefore; node call counters, no real LLM tokens"));
		assertThat(recovered).isEqualTo(trials);
	}

	@AfterAll
	static void writeReport() throws Exception {
		Path output = Path.of("target", "golden-dataset", "engineering-metrics.json");
		Files.createDirectories(output.getParent());
		new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(output.toFile(), REPORT);
	}

	private static RetrievalCase caseOf(String query, String expected, int rank) {
		return new RetrievalCase(query, expected, rank);
	}

	private static Document doc(String name, String text) {
		return new Document(text, Map.of("name", name));
	}

	private static List<Document> vectorRanking(String expected, int expectedRank) {
		List<Document> ranking = new ArrayList<>(CORPUS);
		Document target = ranking.stream().filter(doc -> expected.equals(doc.getMetadata().get("name"))).findFirst().orElseThrow();
		ranking.remove(target);
		ranking.add(Math.min(expectedRank, ranking.size()), target);
		return ranking;
	}

	private static boolean contains(List<Document> docs, String table) {
		return docs.stream().anyMatch(doc -> table.equals(doc.getMetadata().get("name")));
	}

	private static double percent(int numerator, int denominator) {
		return denominator == 0 ? 0.0 : numerator * 100.0 / denominator;
	}

	private static long p95(List<Long> values) {
		long[] sorted = values.stream().mapToLong(Long::longValue).sorted().toArray();
		return sorted[Math.max(0, (int) Math.ceil(sorted.length * 0.95) - 1)];
	}

	private record RetrievalCase(String query, String expectedTable, int expectedRank) {
	}
}
