package com.alibaba.cloud.ai.dataagent.service.dag;

import com.alibaba.cloud.ai.dataagent.vo.GraphNodeResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.springframework.http.codec.ServerSentEvent;
import reactor.core.publisher.Sinks;

import static org.assertj.core.api.Assertions.assertThat;

class DagExecutionEventStreamTest {
	@Test
	void concurrentWorkersProduceOneOrderedStreamWithoutTaskParameters() throws Exception {
		var stream = new DagExecutionEventStream();
		Sinks.Many<ServerSentEvent<GraphNodeResponse>> sink = Sinks.many().unicast().onBackpressureBuffer();
		var received = new CopyOnWriteArrayList<DagExecutionEvent>();
		sink.asFlux().subscribe(sse -> received.add(sse.data().getDagEvent()));
		stream.register("run", "agent-1", sink);
		var task = new DagTask("query", DagPlanAdapter.SQL_QUERY, List.of(), Map.of(), "out",
				Map.of("value", "SELECT secret FROM private_table"));
		stream.emitPlan("run", 1, List.of(task));
		var ready = new CountDownLatch(4);
		var release = new CountDownLatch(1);
		var workers = Executors.newFixedThreadPool(4);
		try {
			for (int i = 0; i < 4; i++) workers.submit(() -> {
				ready.countDown();
				release.await();
				for (int n = 0; n < 5; n++) stream.emit("run", 1, "NODE_RUNNING", task,
						"RUNNING", null, null, 0, null, null);
				return null;
			});
			assertThat(ready.await(2, TimeUnit.SECONDS)).isTrue();
			release.countDown();
		}
		finally {
			workers.shutdown();
			assertThat(workers.awaitTermination(2, TimeUnit.SECONDS)).isTrue();
		}
		assertThat(received).hasSize(21);
		List<Long> sequences = new ArrayList<>();
		received.forEach(event -> sequences.add(event.eventSeq()));
		assertThat(sequences).containsExactly(java.util.stream.LongStream.rangeClosed(1, 21)
				.boxed().toArray(Long[]::new));
		assertThat(com.alibaba.cloud.ai.dataagent.util.JsonUtil.getObjectMapper().writeValueAsString(received))
				.doesNotContain("private_table", "SELECT secret");
		stream.unregister("run");
		stream.emit("run", 1, "NODE_SUCCEEDED", task, "SUCCEEDED", null, null, 0, null, null);
		assertThat(received).hasSize(21);
	}
}
