package com.alibaba.cloud.ai.dataagent.service.dag;

import java.util.List;
import java.util.Map;

/** Immutable task specification. A missing dependency list is never treated as parallel. */
public record DagTask(String id, String type, List<String> dependencies, Map<String, String> inputRefs,
		String outputKey, Map<String, String> parameters) {
}
