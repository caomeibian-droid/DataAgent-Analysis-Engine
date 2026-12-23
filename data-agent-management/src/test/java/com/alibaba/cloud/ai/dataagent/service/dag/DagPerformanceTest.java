package com.alibaba.cloud.ai.dataagent.service.dag;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Artificial 30 ms work: scheduler comparison only, not LLM or database performance. */
class DagPerformanceTest {

	private static DagTask task(String id, String... dependencies) {
		return new DagTask(id, "TEST", List.of(dependencies), Map.of(), id + "Out", Map.of());
	}

	@Test
	void compareSequentialAndParallelOnFixedGraphs() throws Exception {
		Map<String, List<DagTask>> graphs = Map.of(
			"linear", List.of(task("a"), task("b", "a"), task("c", "b"), task("d", "c")),
			"independent", List.of(task("a"), task("b"), task("c"), task("d")),
			"diamond", List.of(task("a"), task("b", "a"), task("c", "a"), task("d", "b", "c")),
			"shared", List.of(task("a"), task("b", "a"), task("c", "a"), task("d", "a")));
		System.out.println("graph,parallel_limit,elapsed_ms,max_concurrent,executions,duplicates,failures");
		try (DagExecutor executor = new DagExecutor()) {
			for (String name : List.of("linear", "independent", "diamond", "shared")) {
				for (int parallel : List.of(1, 2, 4)) {
					AtomicInteger calls = new AtomicInteger();
					var handler = (DagExecutor.TaskHandler) (task, inputs) -> {
						calls.incrementAndGet();
						Thread.sleep(30);
						return task.id();
					};
					executor.execute(graphs.get(name), Set.of("TEST"), handler, parallel, 5000, 1000,
							new AtomicBoolean(false)); // warmup
					calls.set(0);
					long started = System.nanoTime();
					var result = executor.execute(graphs.get(name), Set.of("TEST"), handler, parallel, 5000, 1000,
							new AtomicBoolean(false));
					long elapsed = (System.nanoTime() - started) / 1_000_000;
					long failures = result.status().values().stream()
						.filter(status -> status != DagExecutor.Status.SUCCEEDED).count();
					System.out.printf("%s,%d,%d,%d,%d,%d,%d%n", name, parallel, elapsed,
							result.maxConcurrent(), calls.get(), Math.max(0, calls.get() - graphs.get(name).size()), failures);
				}
			}
		}
	}
}
