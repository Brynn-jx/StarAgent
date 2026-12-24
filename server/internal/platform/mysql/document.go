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
	var reusePlan any
	if doc.Replace {
		if err = lockIdle(ctx, tx, doc.ID); err != nil {
			return err
		}
		var rev int64
		if err = tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(revision_no),0) FROM nexus_agent_document_revision WHERE document_id=?", doc.ID).Scan(&rev); err != nil {
			return err
		}
		if rev != doc.BaseRevision {
			return document.ErrRevisionConflict
		}
		if doc.AutoBuild {
			var planID int64
			err = tx.QueryRowContext(ctx, `SELECT t.plan_id FROM nexus_agent_document d JOIN nexus_agent_document_task t ON t.id=d.last_index_task_id
       WHERE d.id=? AND t.document_id=d.id AND d.file_type=? AND t.task_status=3 AND t.status=1`, doc.ID, doc.FileType).Scan(&planID)
			if err == sql.ErrNoRows {
				return &document.UploadError{Code: 20007, Message: "请使用相同文件格式，或取消自动发布。"}
			}
			if err != nil {
				return err
			}
			reusePlan = planID
		}
		result, e := tx.ExecContext(ctx, `UPDATE nexus_agent_document SET
    metadata_json=COALESCE(?,metadata_json),original_file_name=?,file_type=?,mime_type=?,file_size=?,bucket_name=?,object_name=?,object_url=?,
    parse_status=2,strategy_status=1,index_status=1,parse_error_msg=NULL,parse_text_path=NULL,
    char_count=0,token_count=0,current_plan_id=NULL,last_parse_task_id=NULL,edit_time=NOW()
    WHERE id=? AND knowledge_base_id=? AND status=1`, metadata, doc.OriginalFileName, doc.FileType, doc.MimeType, doc.FileSize, doc.BucketName, doc.ObjectName, doc.ObjectURL, doc.ID, doc.KnowledgeBaseID)
		if e != nil {
			return e
		}
		if n, _ := result.RowsAffected(); n != 1 {
			return document.ErrRevisionConflict
		}
	} else {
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

	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO nexus_agent_document_revision
 (document_id,revision_no,upload_task_id,file_hash,file_type,original_file_name,object_name,reuse_plan_id) VALUES(?,?,?,?,?,?,?,?)`,
		doc.ID, doc.BaseRevision+1, task.ID, doc.FileHash, doc.FileType, doc.OriginalFileName, doc.ObjectName, reusePlan); err != nil {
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
