package com.alibaba.cloud.ai.dataagent.service.dag;

import com.alibaba.cloud.ai.dataagent.service.langfuse.LangfuseService;
import com.alibaba.cloud.ai.dataagent.service.sql.SqlFailureClassifier;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.springframework.stereotype.Component;

/** Low-cardinality metrics and explicit parent context for DAG worker threads. */
@Component
public class DagObservability {
	private final MeterRegistry meters;
	private final Tracer tracer;
	private final LangfuseService langfuse;

	public DagObservability(MeterRegistry meters, Tracer langfuseTracer, LangfuseService langfuse) {
		this.meters = meters;
		this.tracer = langfuseTracer;
		this.langfuse = langfuse;
	}

	public DagExecutor.TaskHandler trace(String runId, long version, DagExecutor.TaskHandler delegate) {
		return (task, inputs) -> {
			Span parent = langfuse.getRootSpan(runId);
			Span span = tracer.spanBuilder("dag.task")
				.setParent(parent == null ? Context.root() : Context.root().with(parent))
				.setAttribute("dag.node.id", task.id())
				.setAttribute("dag.execution.version", version)
				.startSpan();
			try (var ignored = Context.current().with(span).makeCurrent()) {
				String result = delegate.run(task, Map.copyOf(inputs));
				if (DagPlanAdapter.SQL_QUERY.equals(task.type()))
					meters.counter("dataagent.dag.sql.tasks", "status", "succeeded", "category", "none").increment();
				return result;
			}
			catch (Exception error) {
				span.recordException(error);
				if (DagPlanAdapter.SQL_QUERY.equals(task.type()))
					meters.counter("dataagent.dag.sql.tasks", "status", "failed", "category",
						SqlFailureClassifier.classify(error).category().name()).increment();
				throw error;
			}
			finally {
				span.end();
			}
		};
	}

	public void nodeFinished(String type, String status, long executionNanos, long queueNanos) {
		String safeType = switch (type) {
			case "DAG_SQL_QUERY", "DAG_COMBINE", "DAG_YOY", "DAG_RANK", "DAG_SHARE" -> type;
			default -> "OTHER";
		};
		Timer.builder("dataagent.dag.node.duration").tags("type", safeType, "status", status)
			.register(meters).record(Math.max(0, executionNanos), TimeUnit.NANOSECONDS);
		Timer.builder("dataagent.dag.node.queue").tag("type", safeType)
			.register(meters).record(Math.max(0, queueNanos), TimeUnit.NANOSECONDS);
	}

	public void runFinished(String status, long nanos) {
		meters.counter("dataagent.analysis.requests", "status", status).increment();
		Timer.builder("dataagent.analysis.duration").tag("status", status)
			.register(meters).record(Math.max(0, nanos), TimeUnit.NANOSECONDS);
	}

	public void repair() { meters.counter("dataagent.sql.repairs").increment(); }
	public void merged(int count) { if (count > 0) meters.counter("dataagent.dag.queries.merged").increment(count); }
	public void reused(int count) { if (count > 0) meters.counter("dataagent.dag.results.reused").increment(count); }
}
