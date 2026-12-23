-- Opt-in DAG persistence. Apply to the DataAgent management database, not an analysis datasource.
CREATE TABLE IF NOT EXISTS dag_run (
  run_id VARCHAR(100) PRIMARY KEY,
  owner_key VARCHAR(160) NOT NULL,
  agent_id VARCHAR(64) NOT NULL,
  datasource_id VARCHAR(64) NOT NULL,
  authorization_hash VARCHAR(64) NOT NULL,
  plan_hash VARCHAR(64) NOT NULL,
  plan_version INT NOT NULL DEFAULT 1,
  plan_json LONGTEXT NOT NULL,
  data_version VARCHAR(160),
  status VARCHAR(24) NOT NULL,
  epoch INT NOT NULL DEFAULT 0,
  model_calls INT NOT NULL DEFAULT 0,
  lease_until TIMESTAMP NULL,
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  expires_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS dag_task_run (
  run_id VARCHAR(100) NOT NULL,
  task_id VARCHAR(100) NOT NULL,
  output_key VARCHAR(100) NOT NULL,
  status VARCHAR(24) NOT NULL,
  epoch INT NOT NULL DEFAULT 0,
  attempts INT NOT NULL DEFAULT 0,
  output_json LONGTEXT,
  error_category VARCHAR(40),
  error_message VARCHAR(1000),
  retry_after TIMESTAMP NULL,
  started_at TIMESTAMP NULL,
  finished_at TIMESTAMP NULL,
  PRIMARY KEY (run_id, task_id),
  CONSTRAINT fk_dag_task_run FOREIGN KEY (run_id) REFERENCES dag_run(run_id)
);
