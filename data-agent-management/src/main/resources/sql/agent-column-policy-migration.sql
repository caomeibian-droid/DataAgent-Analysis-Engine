-- Apply to the management database before enabling column-policy-enabled.
-- No policy row means legacy table-only authorization. enabled=1 with zero grants denies every column.
CREATE TABLE IF NOT EXISTS agent_column_policy (
  agent_id BIGINT NOT NULL,
  datasource_id INT NOT NULL,
  enabled BOOLEAN NOT NULL,
  PRIMARY KEY (agent_id, datasource_id)
);

CREATE TABLE IF NOT EXISTS agent_column_grant (
  agent_id BIGINT NOT NULL,
  datasource_id INT NOT NULL,
  table_name VARCHAR(128) NOT NULL,
  column_name VARCHAR(128) NOT NULL,
  PRIMARY KEY (agent_id, datasource_id, table_name, column_name),
  CONSTRAINT fk_agent_column_grant_policy FOREIGN KEY (agent_id, datasource_id)
    REFERENCES agent_column_policy (agent_id, datasource_id)
);
