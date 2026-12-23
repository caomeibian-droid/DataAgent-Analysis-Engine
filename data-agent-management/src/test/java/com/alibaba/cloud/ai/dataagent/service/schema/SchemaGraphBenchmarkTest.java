package com.alibaba.cloud.ai.dataagent.service.schema;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.springframework.ai.document.Document;

/** Repeatable in-memory algorithm benchmark; not a database or model benchmark. */
class SchemaGraphBenchmarkTest {

	@Test
	void measureBuildAndSearch() {
		System.out.println("size,density,build_p50_us,build_p95_us,search_p50_us,search_p95_us");
		for (int size : List.of(25, 100, 500, 1000)) {
			for (int density : List.of(1, 4)) {
				List<Document> corpus = corpus(size, density);
				Set<String> allowed = corpus.stream().map(doc -> (String) doc.getMetadata().get("name"))
					.collect(Collectors.toSet());
				SchemaGraphExpander.Limits limits = new SchemaGraphExpander.Limits(5, 4, 200, 5, 12000);
				List<Long> builds = new ArrayList<>();
				List<Long> searches = new ArrayList<>();
				for (int iteration = 0; iteration < 30; iteration++) {
					long start = System.nanoTime();
					var prepared = SchemaGraphExpander.prepare(corpus, allowed);
					long built = System.nanoTime();
					SchemaGraphExpander.expand(prepared, List.of(corpus.get(0), corpus.get(4)), limits);
					long searched = System.nanoTime();
					if (iteration >= 10) {
						builds.add((built - start) / 1000);
						searches.add((searched - built) / 1000);
					}
				}
				System.out.printf("%d,%d,%d,%d,%d,%d%n", size, density, percentile(builds, .5),
						percentile(builds, .95), percentile(searches, .5), percentile(searches, .95));
			}
		}
	}

	@Test
	void measureConcurrentRequests() throws Exception {
		System.out.println("concurrent_size,density,threads,requests,rebuilds,throughput_per_second");
		for (int size : List.of(25, 1000)) {
			for (int density : List.of(1, 4)) {
				List<Document> corpus = corpus(size, density);
				Set<String> allowed = corpus.stream().map(doc -> (String) doc.getMetadata().get("name"))
					.collect(Collectors.toSet());
				var limits = new SchemaGraphExpander.Limits(5, 4, 200, 5, 12000);
				var pool = Executors.newFixedThreadPool(4);
				try {
					List<Callable<Void>> tasks = new ArrayList<>();
					for (int i = 0; i < 40; i++) {
						tasks.add(() -> {
							var prepared = SchemaGraphExpander.prepare(corpus, allowed);
							SchemaGraphExpander.expand(prepared, List.of(corpus.get(0), corpus.get(4)), limits);
							return null;
						});
					}
					pool.invokeAll(tasks.subList(0, 8));
					long start = System.nanoTime();
					for (var future : pool.invokeAll(tasks)) {
						future.get();
					}
					long elapsed = System.nanoTime() - start;
					System.out.printf("%d,%d,4,40,40,%.1f%n", size, density,
							40_000_000_000d / elapsed);
				}
				finally {
					pool.shutdownNow();
				}
			}
		}
	}

	private static long percentile(List<Long> values, double fraction) {
		long[] sorted = values.stream().mapToLong(Long::longValue).sorted().toArray();
		return sorted[Math.min(sorted.length - 1, (int) Math.ceil(sorted.length * fraction) - 1)];
	}

	private static List<Document> corpus(int size, int density) {
		List<Document> documents = new ArrayList<>();
		for (int i = 0; i < size; i++) {
			StringBuilder keys = new StringBuilder();
			for (int step = 1; step <= density && i >= step; step++) {
				if (!keys.isEmpty()) {
					keys.append('、');
				}
				keys.append("t").append(i).append(".ref").append(step).append("=t").append(i - step)
						.append(".id");
			}
			documents.add(new Document("t" + i, Map.of("name", "t" + i, "foreignKey", keys.toString())));
		}
		return documents;
	}
}
