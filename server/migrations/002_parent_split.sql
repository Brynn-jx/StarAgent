CREATE TABLE IF NOT EXISTS nexus_agent_parent_split (
 document_id BIGINT NOT NULL,
 task_id BIGINT NOT NULL,
 parent_id BIGINT NOT NULL,
 split_key CHAR(64) CHARACTER SET ascii NOT NULL,
 seed_positions JSON NOT NULL,
 reused TINYINT NOT NULL,
 PRIMARY KEY(document_id, task_id, parent_id)
) ENGINE=InnoDB;
