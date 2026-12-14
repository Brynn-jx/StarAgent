package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"staragent/server/internal/document"
	"staragent/server/internal/platform/id"
)

type DocumentStore struct {
	db  *sql.DB
	ids *id.Generator
}

func NewDocumentStore(db *sql.DB, ids *id.Generator) *DocumentStore {
	return &DocumentStore{db: db, ids: ids}
}

func (s *DocumentStore) SaveDocumentTaskLog(ctx context.Context, doc document.Document, task document.Task) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var metadata any
	if doc.MetadataJSON != "" {
		metadata = doc.MetadataJSON
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO nexus_agent_document (
			id, document_name, original_file_name, file_type, mime_type, file_size,
			storage_type, bucket_name, object_name, object_url,
			parse_status, strategy_status, index_status,
			knowledge_base_id, knowledge_base_name, metadata_json,
			status, create_time, edit_time
		) VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, NOW(), NOW())`,
		doc.ID, doc.Name, doc.OriginalFileName, doc.FileType, doc.MimeType, doc.FileSize,
		doc.BucketName, doc.ObjectName, doc.ObjectURL,
		doc.ParseStatus, doc.StrategyStatus, doc.IndexStatus,
		doc.KnowledgeBaseID, doc.KnowledgeBaseName, metadata,
	)
	if err != nil {
		return err
	}

	triggerSource := 1
	operatorType := 1
	var operatorID any
	if task.OperatorID > 0 {
		triggerSource = 2
		operatorType = 2
		operatorID = task.OperatorID
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO nexus_agent_document_task (
			id, document_id, task_type, task_status, current_stage,
			trigger_source, retry_count, status, create_time, edit_time
		) VALUES (?, ?, ?, ?, ?, ?, ?, 1, NOW(), NOW())`,
		task.ID, task.DocumentID, task.TaskType, task.TaskStatus, task.CurrentStage,
		triggerSource, task.RetryCount,
	)
	if err != nil {
		return err
	}

	logID, err := s.ids.Next()
	if err != nil {
		return err
	}
	detail := fmt.Sprintf(`{"originalFileName":%q,"fileSize":%d}`, doc.OriginalFileName, doc.FileSize)
	_, err = tx.ExecContext(ctx, `
		INSERT INTO nexus_agent_document_task_log (
			id, task_id, document_id, stage_type, event_type, log_level,
			operator_type, operator_id, content, detail_json,
			status, create_time, edit_time
		) VALUES (?, ?, ?, 1, 2, 1, ?, ?, ?, ?, 1, NOW(), NOW())`,
		logID, task.ID, doc.ID, operatorType, operatorID,
		"文件上传完成，已进入解析与策略推荐队列。", detail,
	)
	if err != nil {
		return err
	}
	return tx.Commit()
}