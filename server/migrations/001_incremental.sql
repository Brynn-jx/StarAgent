CREATE TABLE IF NOT EXISTS nexus_agent_document_revision (
 document_id BIGINT NOT NULL,
 revision_no BIGINT NOT NULL,
 upload_task_id BIGINT NOT NULL,
 reuse_plan_id BIGINT NULL,
 file_hash CHAR(64) CHARACTER SET ascii NOT NULL,
 file_type TINYINT NOT NULL,
 original_file_name VARCHAR(255) NOT NULL,
 object_name VARCHAR(512) NOT NULL,
 created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
 PRIMARY KEY(document_id,revision_no),
 UNIQUE KEY(upload_task_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS nexus_agent_chunk_asset (
 document_id BIGINT NOT NULL,
 asset_id CHAR(64) CHARACTER SET ascii NOT NULL,
 embedding JSON NULL,
 created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
 PRIMARY KEY(document_id,asset_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS nexus_agent_index_release (
 document_id BIGINT NOT NULL,
 task_id BIGINT NOT NULL,
 revision_no BIGINT NOT NULL,
 namespace CHAR(64) CHARACTER SET ascii NOT NULL,
 added INT NOT NULL,
 removed INT NOT NULL,
 reused INT NOT NULL,
 embedded INT NOT NULL,
 created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
 PRIMARY KEY(document_id,task_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS nexus_agent_index_cleanup (
 document_id BIGINT NOT NULL PRIMARY KEY,
 generation BIGINT NOT NULL,
 updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
) ENGINE=InnoDB;
