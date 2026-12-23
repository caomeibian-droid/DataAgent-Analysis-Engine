/*
 * Copyright 2024-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0 (the "License");
 */
package com.alibaba.cloud.ai.dataagent.workflow.dispatcher;

import com.alibaba.cloud.ai.graph.OverAllState;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static com.alibaba.cloud.ai.dataagent.constant.Constant.*;
import static com.alibaba.cloud.ai.graph.StateGraph.END;
import static org.junit.jupiter.api.Assertions.assertEquals;

class SupplementalSchemaRecallDispatcherTest {

	private final SupplementalSchemaRecallDispatcher dispatcher = new SupplementalSchemaRecallDispatcher();

	@Test
	void successReturnsTableRelation() {
		OverAllState state = new OverAllState(Map.of(SCHEMA_SUPPLEMENT_ERROR, ""));
		assertEquals(TABLE_RELATION_NODE, dispatcher.apply(state));
	}

	@Test
	void failureReturnsEnd() {
		OverAllState state = new OverAllState(Map.of(SCHEMA_SUPPLEMENT_ERROR, "vector failed"));
		assertEquals(END, dispatcher.apply(state));
	}

}
