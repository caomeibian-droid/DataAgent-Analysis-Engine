package com.alibaba.cloud.ai.dataagent.mapper;

import com.alibaba.cloud.ai.dataagent.entity.AgentDatasource;
import com.alibaba.cloud.ai.dataagent.service.sql.AgentColumnPolicyService;
import com.alibaba.cloud.ai.dataagent.service.sql.ColumnAccessScope;
import org.junit.jupiter.api.Test;
import org.mybatis.spring.boot.test.autoconfigure.MybatisTest;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.util.ReflectionTestUtils;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@MybatisTest
class AgentColumnPolicyMapperIntegrationTest {
	@Autowired JdbcTemplate jdbc;
	@Autowired AgentColumnPolicyMapper mapper;

	private AgentDatasource active() {
		AgentDatasource active = new AgentDatasource();
		active.setAgentId(1L);
		active.setDatasourceId(3);
		active.setSelectTables(List.of("orders"));
		return active;
	}

	@Test
	void persistedEnabledEmptyPolicyDeniesWhileMissingPolicyKeepsLegacyBehavior() {
		jdbc.execute("CREATE TABLE agent_column_policy (agent_id BIGINT, datasource_id INT, enabled BOOLEAN NOT NULL, PRIMARY KEY(agent_id,datasource_id))");
		jdbc.execute("CREATE TABLE agent_column_grant (agent_id BIGINT, datasource_id INT, table_name VARCHAR(128), column_name VARCHAR(128), PRIMARY KEY(agent_id,datasource_id,table_name,column_name))");
		AgentColumnPolicyService service = new AgentColumnPolicyService(mapper);
		ReflectionTestUtils.setField(service, "featureEnabled", true);
		assertThat(service.scope(active()).enabled()).isFalse();
		jdbc.update("INSERT INTO agent_column_policy VALUES (1,3,TRUE)");
		ColumnAccessScope empty = service.scope(active());
		assertThat(empty.enabled()).isTrue();
		assertThat(empty.allows("orders", "id")).isFalse();
		jdbc.update("INSERT INTO agent_column_grant VALUES (1,3,'orders','id')");
		assertThat(service.scope(active()).allows("orders", "id")).isTrue();
		assertThat(service.scope(active()).allows("orders", "secret")).isFalse();
	}
}
