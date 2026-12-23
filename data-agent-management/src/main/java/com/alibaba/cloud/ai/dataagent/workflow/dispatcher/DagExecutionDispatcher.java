package com.alibaba.cloud.ai.dataagent.workflow.dispatcher;

import com.alibaba.cloud.ai.dataagent.util.StateUtil;
import com.alibaba.cloud.ai.graph.OverAllState;
import com.alibaba.cloud.ai.graph.action.EdgeAction;

import static com.alibaba.cloud.ai.dataagent.constant.Constant.*;
import static com.alibaba.cloud.ai.graph.StateGraph.END;

/** Successful DAG results use the existing report node; failures end with their reason. */
public final class DagExecutionDispatcher implements EdgeAction {

	@Override
	public String apply(OverAllState state) {
		return StateUtil.getObjectValue(state, DAG_SUCCESS, Boolean.class, false) ? REPORT_GENERATOR_NODE : END;
	}
}
