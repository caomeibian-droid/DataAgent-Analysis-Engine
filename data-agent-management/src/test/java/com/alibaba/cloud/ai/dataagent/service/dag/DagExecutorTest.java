package com.alibaba.cloud.ai.dataagent.service.dag;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DagExecutorTest {

	private final DagExecutor executor = new DagExecutor();

	private static final Set<String> TYPES = Set.of("TEST");

	@AfterEach
	void tearDown() {
		executor.close();
	}

	private static DagTask task(String id, List<String> dependencies, Map<String, String> refs) {
		return new DagTask(id, "TEST", dependencies, refs, id + "Out", Map.of());
	}

	private DagExecutor.Result run(List<DagTask> tasks, DagExecutor.TaskHandler handler, int parallel)
			throws Exception {
		return executor.execute(tasks, TYPES, handler, parallel, 3000, 1000, new AtomicBoolean(false));
	}

	@Test
	void singleTaskAndLinearDependency() throws Exception {
		var result = run(List.of(task("first", List.of(), Map.of()),
			task("second", List.of("first"), Map.of("input", "firstOut"))),
			(task, inputs) -> task.id().equals("first") ? "one" : inputs.get("input") + "-two", 2);
		assertThat(result.outputs().get("secondOut")).isEqualTo("one-two");
		assertThat(result.maxConcurrent()).isEqualTo(1);
	}

	@Test
	void independentTasksRunTogetherWithinLimit() throws Exception {
		CountDownLatch started = new CountDownLatch(2);
		CountDownLatch release = new CountDownLatch(1);
		var caller = Executors.newSingleThreadExecutor();
		try {
			var future = caller.submit(() -> run(List.of(task("left", List.of(), Map.of()),
				task("right", List.of(), Map.of())), (task, inputs) -> {
				started.countDown();
				release.await(2, TimeUnit.SECONDS);
				return task.id();
			}, 2));
			assertThat(started.await(2, TimeUnit.SECONDS)).isTrue();
			release.countDown();
			assertThat(future.get(3, TimeUnit.SECONDS).maxConcurrent()).isEqualTo(2);
		}
		finally {
			caller.shutdownNow();
		}
	}

	@Test
	void diamondSharesUpstreamResultOnce() throws Exception {
		AtomicInteger upstreamCalls = new AtomicInteger();
		var tasks = List.of(task("source", List.of(), Map.of()),
			task("left", List.of("source"), Map.of("shared", "sourceOut")),
			task("right", List.of("source"), Map.of("shared", "sourceOut")),
			task("join", List.of("left", "right"), Map.of("l", "leftOut", "r", "rightOut")));
		var result = run(tasks, (task, inputs) -> {
			if (task.id().equals("source")) {
				upstreamCalls.incrementAndGet();
				return "sales";
			}
			return task.id().equals("join") ? inputs.get("l") + inputs.get("r")
					: inputs.get("shared") + task.id();
		}, 2);
		assertThat(upstreamCalls.get()).isEqualTo(1);
		assertThat(result.outputs().get("joinOut")).isEqualTo("salesleftsalesright");
		assertThat(result.status().values()).containsOnly(DagExecutor.Status.SUCCEEDED);
	}

	@Test
	void failureSkipsDependentsButIndependentBranchFinishes() throws Exception {
		var result = run(List.of(task("bad", List.of(), Map.of()), task("child", List.of("bad"), Map.of()),
			task("other", List.of(), Map.of())), (task, inputs) -> {
			if (task.id().equals("bad")) {
				throw new IllegalStateException("boom");
			}
			return task.id();
		}, 2);
		assertThat(result.status().get("bad")).isEqualTo(DagExecutor.Status.FAILED);
		assertThat(result.status().get("child")).isEqualTo(DagExecutor.Status.SKIPPED);
		assertThat(result.status().get("other")).isEqualTo(DagExecutor.Status.SUCCEEDED);
	}

	@Test
	void concurrentRequestsHaveSeparateOutputs() throws Exception {
		var callers = Executors.newFixedThreadPool(2);
		try {
			var first = callers.submit(() -> run(List.of(task("same", List.of(), Map.of())),
					(task, inputs) -> "user-one", 1));
			var second = callers.submit(() -> run(List.of(task("same", List.of(), Map.of())),
					(task, inputs) -> "user-two", 1));
			assertThat(first.get().outputs().get("sameOut")).isEqualTo("user-one");
			assertThat(second.get().outputs().get("sameOut")).isEqualTo("user-two");
		}
		finally {
			callers.shutdownNow();
		}
	}

	@Test
	void activeCancellationDiscardsLateResult() throws Exception {
		AtomicBoolean cancelled = new AtomicBoolean(false);
		CountDownLatch started = new CountDownLatch(1);
		CountDownLatch release = new CountDownLatch(1);
		var caller = Executors.newSingleThreadExecutor();
		try {
			var future = caller.submit(() -> executor.execute(List.of(task("slow", List.of(), Map.of())), TYPES,
					(task, inputs) -> {
						started.countDown();
						release.await(2, TimeUnit.SECONDS);
						return "late";
					}, 1, 3000, 1000, cancelled));
			assertThat(started.await(2, TimeUnit.SECONDS)).isTrue();
			cancelled.set(true);
			var result = future.get(2, TimeUnit.SECONDS);
			release.countDown();
			assertThat(result.status().get("slow")).isEqualTo(DagExecutor.Status.CANCELLED);
			assertThat(result.outputs()).isEmpty();
		}
		finally {
			caller.shutdownNow();
		}
	}

	@Test
	void validationRejectsDuplicateMissingSelfCycleAndReferences() {
		assertThatThrownBy(() -> DagPlanValidator.validate(List.of(task("a", List.of(), Map.of()),
				task("a", List.of(), Map.of())), TYPES, 32, 12)).hasMessageContaining("Duplicate task id");
		assertThatThrownBy(() -> DagPlanValidator.validate(List.of(task("a", List.of("missing"), Map.of())),
				TYPES, 32, 12)).hasMessageContaining("Unknown or self");
		assertThatThrownBy(() -> DagPlanValidator.validate(List.of(task("a", List.of("a"), Map.of())),
				TYPES, 32, 12)).hasMessageContaining("Unknown or self");
		assertThatThrownBy(() -> DagPlanValidator.validate(List.of(task("a", List.of("b"), Map.of()),
				task("b", List.of("a"), Map.of())), TYPES, 32, 12)).hasMessageContaining("cycle");
		assertThatThrownBy(() -> DagPlanValidator.validate(List.of(task("a", List.of(), Map.of()),
				task("b", List.of("a"), Map.of("x", "missingOut"))), TYPES, 32, 12))
			.hasMessageContaining("Invalid result reference");
	}

	@Test
	void simultaneousParentsReleaseChildOnlyOnce() throws Exception {
		CountDownLatch bothStarted = new CountDownLatch(2);
		CountDownLatch release = new CountDownLatch(1);
		AtomicInteger childCalls = new AtomicInteger();
		var caller = Executors.newSingleThreadExecutor();
		try {
			var future = caller.submit(() -> run(List.of(task("left", List.of(), Map.of()),
				task("right", List.of(), Map.of()),
				task("child", List.of("left", "right"), Map.of())), (task, inputs) -> {
				if (task.id().equals("child")) {
					childCalls.incrementAndGet();
				}
				else {
					bothStarted.countDown();
					release.await(2, TimeUnit.SECONDS);
				}
				return task.id();
			}, 2));
			assertThat(bothStarted.await(2, TimeUnit.SECONDS)).isTrue();
			release.countDown();
			assertThat(future.get(3, TimeUnit.SECONDS).status().get("child"))
				.isEqualTo(DagExecutor.Status.SUCCEEDED);
			assertThat(childCalls.get()).isEqualTo(1);
		}
		finally {
			caller.shutdownNow();
		}
	}

	@Test
	void validationLimitsNodeCountDepthAndTaskType() {
		assertThatThrownBy(() -> DagPlanValidator.validate(List.of(task("one", List.of(), Map.of()),
				task("two", List.of(), Map.of())), TYPES, 1, 12)).hasMessageContaining("node count");
		assertThatThrownBy(() -> DagPlanValidator.validate(List.of(task("one", List.of(), Map.of()),
				task("two", List.of("one"), Map.of())), TYPES, 32, 1)).hasMessageContaining("depth");
		DagTask unsafe = new DagTask("unsafe", "WRITE_SQL", List.of(), Map.of(), "out", Map.of());
		assertThatThrownBy(() -> DagPlanValidator.validate(List.of(unsafe), TYPES, 32, 12))
			.hasMessageContaining("Unsupported task type");
	}

	@Test
	void resultSizeLimitFailsTaskBeforeDownstream() throws Exception {
		var result = executor.execute(List.of(task("large", List.of(), Map.of()),
			task("dependent", List.of("large"), Map.of())), TYPES, (task, inputs) -> "1234567890",
			1, 3000, 3, new AtomicBoolean(false));
		assertThat(result.status().get("large")).isEqualTo(DagExecutor.Status.FAILED);
		assertThat(result.status().get("dependent")).isEqualTo(DagExecutor.Status.SKIPPED);
	}
}
