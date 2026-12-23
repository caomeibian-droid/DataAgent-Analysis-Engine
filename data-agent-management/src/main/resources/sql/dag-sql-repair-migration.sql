-- Apply once to an existing DAG management database before enabling persisted SQL repair.
ALTER TABLE dag_run ADD COLUMN model_calls INT NOT NULL DEFAULT 0;
