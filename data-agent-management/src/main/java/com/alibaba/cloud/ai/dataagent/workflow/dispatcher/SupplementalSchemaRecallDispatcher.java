/*
 * Copyright 2024-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0 (the "License");
 */
package com.alibaba.cloud.ai.dataagent.workflow.dispatcher;

import com.alibaba.cloud.ai.dataagent.util.StateUtil;
import com.alibaba.cloud.ai.graph.OverAllState;
import com.alibaba.cloud.ai.graph.action.EdgeAction;

import static com.alibaba.cloud.ai.dataagent.constant.Constant.SCHEMA_SUPPLEMENT_ERROR;
import static com.alibaba.cloud.ai.dataagent.constant.Constant.TABLE_RELATION_NODE;
import static com.alibaba.cloud.ai.graph.StateGraph.END;

public class SupplementalSchemaRecallDispatcher implements EdgeAction {

	@Override
	public String apply(OverAllState state) {
		String error = StateUtil.getStringValue(state, SCHEMA_SUPPLEMENT_ERROR, "");
		return error.isBlank() ? TABLE_RELATION_NODE : END;
	}

}
