package com.alibaba.cloud.ai.dataagent.mapper;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Options;
import java.util.List;

/** Read-only policy access. Policy updates are made transactionally by management migrations/admin tooling. */
@Mapper
public interface AgentColumnPolicyMapper {

	@Select("SELECT enabled FROM agent_column_policy WHERE agent_id = #{agentId} AND datasource_id = #{datasourceId}")
	@Options(useCache = false, flushCache = Options.FlushCachePolicy.TRUE)
	Boolean enabled(@Param("agentId") long agentId, @Param("datasourceId") int datasourceId);

	@Select("SELECT CONCAT(table_name, '.', column_name) FROM agent_column_grant WHERE agent_id = #{agentId} AND datasource_id = #{datasourceId}")
	@Options(useCache = false, flushCache = Options.FlushCachePolicy.TRUE)
	List<String> grants(@Param("agentId") long agentId, @Param("datasourceId") int datasourceId);
}
