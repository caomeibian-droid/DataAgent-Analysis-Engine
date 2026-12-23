package com.alibaba.cloud.ai.dataagent.service.dag;

import com.alibaba.cloud.ai.dataagent.service.langfuse.LangfuseService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DagObservabilityTest {
	@Test
	void recordsBoundedMetricsWithoutRunIdOrSqlLabels() throws Exception {
		var meters = new SimpleMeterRegistry();
		var observability = new DagObservability(meters, OpenTelemetry.noop().getTracer("test"),
				mock(LangfuseService.class));
		var task = new DagTask("query-1", DagPlanAdapter.SQL_QUERY, List.of(), Map.of(), "sales", Map.of());
		assertEquals("ok", observability.trace("secret-run-id", 1, (ignored, inputs) -> "ok")
				.run(task, Map.of()));
		observability.nodeFinished(task.type(), "succeeded", 1_000_000, 2_000_000);
		observability.runFinished("succeeded", 3_000_000);
		assertEquals(1, meters.get("dataagent.dag.sql.tasks").counter().count());
		assertEquals(1, meters.get("dataagent.analysis.requests").counter().count());
		assertTrue(meters.getMeters().stream().flatMap(meter -> meter.getId().getTags().stream())
				.noneMatch(tag -> tag.getValue().contains("secret-run-id")));
	}

	@Test
	void carriesEachRunTraceToItsWorkerWithoutCrossRequestLeakage() throws Exception {
		var provider = SdkTracerProvider.builder().build();
		var workers = Executors.newFixedThreadPool(2);
		try {
			var tracer = provider.get("test");
			var langfuse = mock(LangfuseService.class);
			var first = tracer.spanBuilder("first").startSpan();
			var second = tracer.spanBuilder("second").startSpan();
			when(langfuse.getRootSpan("first-run")).thenReturn(first);
			when(langfuse.getRootSpan("second-run")).thenReturn(second);
			var observability = new DagObservability(new SimpleMeterRegistry(), tracer, langfuse);
			var task = new DagTask("node", DagPlanAdapter.COMBINE, List.of(), Map.of(), "out", Map.of());
			var a = workers.submit(() -> observability.trace("first-run", 1,
				(ignored, inputs) -> Span.current().getSpanContext().getTraceId()).run(task, Map.of()));
			var b = workers.submit(() -> observability.trace("second-run", 1,
				(ignored, inputs) -> Span.current().getSpanContext().getTraceId()).run(task, Map.of()));
			assertEquals(first.getSpanContext().getTraceId(), a.get(5, TimeUnit.SECONDS));
			assertEquals(second.getSpanContext().getTraceId(), b.get(5, TimeUnit.SECONDS));
			assertNotEquals(a.get(), b.get());
			first.end();
			second.end();
		}
		finally {
			workers.shutdownNow();
			provider.close();
		}
	}
}
