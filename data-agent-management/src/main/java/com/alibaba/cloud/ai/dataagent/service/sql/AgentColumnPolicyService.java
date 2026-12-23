package com.alibaba.cloud.ai.dataagent.service.sql;

import com.alibaba.cloud.ai.dataagent.entity.AgentDatasource;
import com.alibaba.cloud.ai.dataagent.mapper.AgentColumnPolicyMapper;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/** Resolves a fresh policy snapshot for each request; a failed enabled policy read fails closed. */
@Service
@RequiredArgsConstructor
public class AgentColumnPolicyService {

	private final AgentColumnPolicyMapper mapper;

	@Value("${spring.ai.alibaba.data-agent.column-policy-enabled:false}")
	private boolean featureEnabled;

	public ColumnAccessScope scope(AgentDatasource datasource) {
		if (!featureEnabled) return ColumnAccessScope.disabled();
		if (datasource == null || datasource.getAgentId() == null || datasource.getDatasourceId() == null
				|| datasource.getSelectTables() == null || datasource.getSelectTables().isEmpty()) {
			throw new SecurityException("Missing Agent column authorization context");
		}
		Boolean enabled = mapper.enabled(datasource.getAgentId(), datasource.getDatasourceId());
		if (!Boolean.TRUE.equals(enabled)) return ColumnAccessScope.disabled();
		Set<String> allowedTables = new HashSet<>(datasource.getSelectTables().stream()
				.map(ColumnAccessScope::normalize).toList());
		Map<String, Set<String>> grants = new HashMap<>();
		for (String entry : mapper.grants(datasource.getAgentId(), datasource.getDatasourceId())) {
			String[] parts = entry == null ? new String[0] : entry.split("\\.", -1);
			if (parts.length != 2 || !valid(parts[0]) || !valid(parts[1])
					|| !allowedTables.contains(ColumnAccessScope.normalize(parts[0]))) {
				throw new SecurityException("Invalid Agent column authorization record");
			}
			grants.computeIfAbsent(parts[0], ignored -> new HashSet<>()).add(ColumnAccessScope.normalize(parts[1]));
		}
		return new ColumnAccessScope(true, grants);
	}

	private static boolean valid(String identifier) {
		return identifier.matches("[A-Za-z_][A-Za-z0-9_]*");
	}
}
