package com.alibaba.cloud.ai.dataagent.service.dag;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.stereotype.Component;
import org.springframework.beans.factory.annotation.Autowired;

/** One coordinator per request; worker tasks never mutate Graph State or schedule children. */
@Component
public final class DagExecutor implements AutoCloseable {

	public enum Status { PENDING, READY, RUNNING, SUCCEEDED, FAILED, CANCELLED, SKIPPED }

	@FunctionalInterface
	public interface TaskHandler {
		String run(DagTask task, Map<String, String> inputs) throws Exception;
	}

	public record Result(Map<String, Status> status, Map<String, String> outputs, Map<String, String> errors,
			int maxConcurrent) {
	}

	public interface TaskListener {
		default void ready(DagTask task) { }
		default void skipped(DagTask task) { }
		void started(DagTask task);

		void succeeded(DagTask task, String value);

		void failed(DagTask task, Exception error);
	}

	private static final TaskListener NOOP = new TaskListener() {
		public void started(DagTask task) { }
		public void succeeded(DagTask task, String value) { }
		public void failed(DagTask task, Exception error) { }
	};

	private record Outcome(String id, String value, Exception error) {
	}

	private final ThreadPoolExecutor workers = new ThreadPoolExecutor(4, 4, 0, TimeUnit.MILLISECONDS,
			new ArrayBlockingQueue<>(64), new ThreadPoolExecutor.AbortPolicy());
	private MeterRegistry meters;

	@Autowired(required = false)
	void bindMeters(MeterRegistry meters) {
		this.meters = meters;
		Gauge.builder("dataagent.dag.workers.active", workers, ThreadPoolExecutor::getActiveCount).register(meters);
		Gauge.builder("dataagent.dag.workers.queued", workers, pool -> pool.getQueue().size()).register(meters);
	}

	public Result execute(List<DagTask> tasks, Set<String> allowedTypes, TaskHandler handler, int perRequestLimit,
			long timeoutMillis, int maxResultCharacters, AtomicBoolean cancelled) throws InterruptedException {
		return execute(tasks, allowedTypes, handler, perRequestLimit, timeoutMillis, maxResultCharacters,
				cancelled, Map.of(), NOOP);
	}

	public Result execute(List<DagTask> tasks, Set<String> allowedTypes, TaskHandler handler, int perRequestLimit,
			long timeoutMillis, int maxResultCharacters, AtomicBoolean cancelled,
			Map<String, String> reusableOutputs, TaskListener listener) throws InterruptedException {
		DagPlanValidator.validate(tasks, allowedTypes, 32, 12);
		if (perRequestLimit < 1 || perRequestLimit > 4 || timeoutMillis < 1 || maxResultCharacters < 1) {
			throw new IllegalArgumentException("Invalid DAG execution limits");
		}
		Map<String, DagTask> byId = new LinkedHashMap<>();
		Map<String, Integer> remaining = new HashMap<>();
		Map<String, List<String>> children = new HashMap<>();
		Map<String, Status> status = new LinkedHashMap<>();
		Map<String, String> outputs = new HashMap<>();
		Set<String> validKeys = tasks.stream().map(DagTask::outputKey).collect(java.util.stream.Collectors.toSet());
		if (!validKeys.containsAll(reusableOutputs.keySet())) {
			throw new IllegalArgumentException("Reusable output does not belong to plan");
		}
		for (DagTask task : tasks) {
			if (reusableOutputs.containsKey(task.outputKey())) {
				if (reusableOutputs.get(task.outputKey()) == null || task.dependencies().stream().anyMatch(dependency ->
					tasks.stream().noneMatch(parent -> parent.id().equals(dependency)
						&& reusableOutputs.containsKey(parent.outputKey())))) {
					throw new IllegalArgumentException("Reusable output has missing dependencies: " + task.id());
				}
			}
		}
		outputs.putAll(reusableOutputs);
		Map<String, String> errors = new HashMap<>();
		ArrayDeque<String> ready = new ArrayDeque<>();
		for (DagTask task : tasks) {
			byId.put(task.id(), task);
			int pending = (int) task.dependencies().stream()
				.filter(dependency -> tasks.stream().noneMatch(parent -> parent.id().equals(dependency)
						&& reusableOutputs.containsKey(parent.outputKey()))).count();
			remaining.put(task.id(), pending);
			boolean reused = reusableOutputs.containsKey(task.outputKey());
			status.put(task.id(), reused ? Status.SUCCEEDED : pending == 0 ? Status.READY : Status.PENDING);
			if (!reused && pending == 0) {
				ready.add(task.id());
			}
			for (String dependency : task.dependencies()) {
				children.computeIfAbsent(dependency, ignored -> new ArrayList<>()).add(task.id());
			}
		}
		for (DagTask task : tasks) {
			if (status.get(task.id()) == Status.READY) listener.ready(task);
		}
		ExecutorCompletionService<Outcome> completion = new ExecutorCompletionService<>(workers);
		Map<Future<Outcome>, String> active = new HashMap<>();
		long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
		int maxRunning = 0;
		try {
		while (true) {
			if (cancelled.get() || System.nanoTime() >= deadline) {
				active.keySet().forEach(future -> future.cancel(true));
				status.replaceAll((id, value) -> value == Status.SUCCEEDED || value == Status.FAILED
						|| value == Status.SKIPPED ? value : Status.CANCELLED);
				return result(status, outputs, errors, maxRunning);
			}
			while (!ready.isEmpty() && active.size() < perRequestLimit) {
				String id = ready.removeFirst();
				if (status.get(id) != Status.READY) {
					continue;
				}
				DagTask task = byId.get(id);
				Map<String, String> inputs = new HashMap<>();
				task.inputRefs().forEach((alias, outputKey) -> inputs.put(alias, outputs.get(outputKey)));
				listener.started(task);
				status.put(id, Status.RUNNING);
				try {
					Future<Outcome> future = completion.submit(() -> {
						try {
							String value = handler.run(task, Map.copyOf(inputs));
							if (value == null || value.length() > maxResultCharacters) {
								throw new IllegalStateException("Task result missing or exceeds memory limit: " + task.id());
							}
							return new Outcome(id, value, null);
						}
						catch (Exception error) {
							return new Outcome(id, null, error);
						}
					});
					active.put(future, id);
				}
				catch (RuntimeException rejected) {
					// The global worker queue is bounded; saturation is visible without request-specific labels.
					if (meters != null) meters.counter("dataagent.dag.workers.rejected").increment();
					status.put(id, Status.FAILED);
					errors.put(id, "Global DAG executor is saturated");
					skipDescendants(id, children, status, byId, listener);
				}
			}
			maxRunning = Math.max(maxRunning, active.size());
			if (active.isEmpty()) {
				return result(status, outputs, errors, maxRunning);
			}
			Future<Outcome> completed = completion.poll(50, TimeUnit.MILLISECONDS);
			if (completed == null) {
				continue;
			}
			String id = active.remove(completed);
			if (id == null) {
				continue;
			}
			try {
				Outcome outcome = completed.get();
				if (outcome.error() != null) {
					listener.failed(byId.get(id), outcome.error());
					status.put(id, Status.FAILED);
					errors.put(id, outcome.error().getMessage());
						skipDescendants(id, children, status, byId, listener);
				}
				else {
					listener.succeeded(byId.get(id), outcome.value());
					status.put(id, Status.SUCCEEDED);
					outputs.put(byId.get(id).outputKey(), outcome.value());
					for (String child : children.getOrDefault(id, List.of())) {
						if (status.get(child) == Status.PENDING && remaining.merge(child, -1, Integer::sum) == 0) {
							status.put(child, Status.READY);
								listener.ready(byId.get(child));
							ready.add(child);
						}
					}
				}
			}
			catch (java.util.concurrent.ExecutionException error) {
				listener.failed(byId.get(id), new IllegalStateException(error.getCause()));
				status.put(id, Status.FAILED);
				errors.put(id, String.valueOf(error.getCause()));
					skipDescendants(id, children, status, byId, listener);
			}
		}
		}
		catch (InterruptedException interruption) {
			active.keySet().forEach(future -> future.cancel(true));
			Thread.currentThread().interrupt();
			throw interruption;
		}
		catch (RuntimeException persistenceFailure) {
			active.keySet().forEach(future -> future.cancel(true));
			if (cancelled.get()) {
				status.replaceAll((id, value) -> value == Status.SUCCEEDED || value == Status.FAILED
						|| value == Status.SKIPPED ? value : Status.CANCELLED);
				return result(status, outputs, errors, maxRunning);
			}
			throw persistenceFailure;
		}
	}

	private static void skipDescendants(String parent, Map<String, List<String>> children, Map<String, Status> status,
			Map<String, DagTask> byId, TaskListener listener) {
		for (String child : children.getOrDefault(parent, List.of())) {
			if (status.get(child) == Status.PENDING || status.get(child) == Status.READY) {
				status.put(child, Status.SKIPPED);
				listener.skipped(byId.get(child));
				skipDescendants(child, children, status, byId, listener);
			}
		}
	}

	private static Result result(Map<String, Status> status, Map<String, String> outputs,
			Map<String, String> errors, int maxRunning) {
		return new Result(Map.copyOf(status), Map.copyOf(outputs), Map.copyOf(errors), maxRunning);
	}

	@Override
	public void close() {
		workers.shutdownNow();
	}
}
