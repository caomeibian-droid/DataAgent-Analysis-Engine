package com.alibaba.cloud.ai.dataagent.service.dag;

import java.time.Instant;
import java.util.List;

/** Display-only event. SQL, task parameters, results and raw exceptions stay on the server. */
public record DagExecutionEvent(String runId, long executionVersion, long eventSeq, String type,
		String nodeId, String nodeType, List<String> dependencies, String status,
		Instant startedAt, Instant finishedAt, Long durationMillis, Integer repairCount,
		String errorCategory, String resultSummary, List<DagNodeSummary> plan) {
	public record DagNodeSummary(String id, String type, List<String> dependencies) { }
}
