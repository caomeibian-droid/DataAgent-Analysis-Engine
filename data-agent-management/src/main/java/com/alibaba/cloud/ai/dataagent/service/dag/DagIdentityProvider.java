package com.alibaba.cloud.ai.dataagent.service.dag;

/** Future authenticated user integration must supply this from server-verified claims. */
public interface DagIdentityProvider {

	record Identity(String userId, String agentId) { }

	Identity currentIdentity();
}
