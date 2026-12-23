package com.alibaba.cloud.ai.dataagent.service.dag;

import com.alibaba.cloud.ai.dataagent.enums.GraphEventType;
import com.alibaba.cloud.ai.dataagent.enums.TextType;
import com.alibaba.cloud.ai.dataagent.vo.GraphNodeResponse;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Sinks;

/** Sends DAG lifecycle events only to the SSE stream that owns this Graph run. */
@Component
public class DagExecutionEventStream {
	private final ConcurrentHashMap<String, Channel> channels = new ConcurrentHashMap<>();

	private static final class Channel {
		final String agentId;
		final Sinks.Many<ServerSentEvent<GraphNodeResponse>> sink;
		final AtomicLong sequence = new AtomicLong();
		Channel(String agentId, Sinks.Many<ServerSentEvent<GraphNodeResponse>> sink) {
			this.agentId = agentId;
			this.sink = sink;
		}
	}

	public void register(String runId, String agentId, Sinks.Many<ServerSentEvent<GraphNodeResponse>> sink) {
		channels.put(runId, new Channel(agentId, sink));
	}

	public void unregister(String runId) {
		channels.remove(runId);
	}

	public void emit(String runId, long version, String type, DagTask task, String status,
			Instant started, Instant finished, Integer repairs, String errorCategory, String summary) {
		emitInternal(runId, version, type, task, status, started, finished, repairs, errorCategory, summary, List.of());
	}

	public void emitPlan(String runId, long version, List<DagTask> tasks) {
		var plan = tasks.stream().map(task -> new DagExecutionEvent.DagNodeSummary(task.id(), task.type(),
				List.copyOf(task.dependencies()))).toList();
		emitInternal(runId, version, "PLAN_CREATED", null, "PENDING", null, null, null, null,
				"任务数 " + tasks.size(), plan);
	}

	private void emitInternal(String runId, long version, String type, DagTask task, String status,
			Instant started, Instant finished, Integer repairs, String errorCategory, String summary,
			List<DagExecutionEvent.DagNodeSummary> plan) {
		Channel channel = channels.get(runId);
		if (channel == null) return;
		// Serialize sequence assignment and sink emission across concurrent worker callbacks.
		synchronized (channel) {
			if (channels.get(runId) != channel) return;
			long sequence = channel.sequence.incrementAndGet();
			Long duration = started == null || finished == null ? null
					: Math.max(0, java.time.Duration.between(started, finished).toMillis());
			var event = new DagExecutionEvent(runId, version, sequence, type,
					task == null ? null : task.id(), task == null ? null : task.type(),
					task == null ? List.of() : List.copyOf(task.dependencies()), status,
					started, finished, duration, repairs, errorCategory, summary, plan);
			var response = GraphNodeResponse.builder().agentId(channel.agentId).threadId(runId)
					.eventType(GraphEventType.DAG_EXECUTION).nodeName("DagExecutionNode")
					.textType(TextType.TEXT).text("").dagEvent(event).build();
			try {
				channel.sink.emitNext(ServerSentEvent.builder(response).build(),
						Sinks.EmitFailureHandler.busyLooping(java.time.Duration.ofMillis(100)));
			}
			catch (RuntimeException disconnected) {
				// The owner stream has gone away; a later authenticated status API is required for resync.
			}
		}
	}
}
