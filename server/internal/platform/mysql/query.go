package mysql

import (
	"context"
	"database/sql"

	"staragent/server/internal/document"
)

func (s *DocumentStore) FindProgressDocument(ctx context.Context, documentID int64) (document.ProgressDocument, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, file_type, parse_status, strategy_status, index_status, parse_error_msg, current_plan_id
		FROM nexus_agent_document
		WHERE id = ? AND status = 1`, documentID)
	var doc document.ProgressDocument
	var parseError sql.NullString
	var planID sql.NullInt64
	err := row.Scan(&doc.ID, &doc.FileType, &doc.ParseStatus, &doc.StrategyStatus, &doc.IndexStatus, &parseError, &planID)
	if err != nil {
		return document.ProgressDocument{}, err
	}
	doc.ParseErrorMsg = parseError.String
	doc.CurrentPlanID = planID.Int64
	return doc, nil
}

func (s *DocumentStore) FindDocumentDetail(ctx context.Context, documentID int64) (document.DocumentDetailSource, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, document_name, original_file_name, file_type, mime_type, file_size,
			parse_status, strategy_status, index_status, parse_error_msg,
			knowledge_base_id, knowledge_base_name, current_plan_id, create_time
		FROM nexus_agent_document
		WHERE id = ? AND status = 1`, documentID)
	var doc document.DocumentDetailSource
	var mime, parseError, baseName sql.NullString
	var planID sql.NullInt64
	var created sql.NullTime
	err := row.Scan(
		&doc.ID, &doc.Name, &doc.OriginalFileName, &doc.FileType, &mime, &doc.FileSize,
		&doc.ParseStatus, &doc.StrategyStatus, &doc.IndexStatus, &parseError,
		&doc.KnowledgeBaseID, &baseName, &planID, &created,
	)
	if err != nil {
		return document.DocumentDetailSource{}, err
	}
	doc.MimeType = mime.String
	doc.ParseErrorMsg = parseError.String
	doc.KnowledgeBaseName = baseName.String
	doc.CurrentPlanID = planID.Int64
	if created.Valid {
		doc.CreateTime = created.Time
	}
	return doc, nil
}

func (s *DocumentStore) FindProgressTask(ctx context.Context, taskID int64) (document.ProgressTask, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, document_id, task_type, task_status, current_stage, error_msg
		FROM nexus_agent_document_task
		WHERE id = ? AND status = 1`, taskID)
	return scanProgressTask(row)
}

func (s *DocumentStore) FindLatestTask(ctx context.Context, documentID int64) (document.ProgressTask, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, document_id, task_type, task_status, current_stage, error_msg
		FROM nexus_agent_document_task
		WHERE document_id = ? AND status = 1
		ORDER BY id DESC
		LIMIT 1`, documentID)
	return scanProgressTask(row)
}

// FindLatestParseTask 读取这篇文档最新的一条解析任务。
// 确认策略后，要靠它找到任务，再把阶段改成策略确认并写日志。
func (s *DocumentStore) FindLatestParseTask(ctx context.Context, documentID int64) (document.ProgressTask, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, document_id, task_type, task_status, current_stage, error_msg
		FROM nexus_agent_document_task
		WHERE document_id = ? AND task_type = 1 AND status = 1
		ORDER BY id DESC
		LIMIT 1`, documentID)
	return scanProgressTask(row)
}

func scanProgressTask(row *sql.Row) (document.ProgressTask, error) {
	var task document.ProgressTask
	var errorMsg sql.NullString
	err := row.Scan(&task.ID, &task.DocumentID, &task.TaskType, &task.TaskStatus, &task.CurrentStage, &errorMsg)
	if err != nil {
		return document.ProgressTask{}, err
	}
	task.ErrorMsg = errorMsg.String
	return task, nil
}

func (s *DocumentStore) CountTaskLogs(ctx context.Context, taskID int64) (int64, error) {
	var total int64
	err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM nexus_agent_document_task_log
		WHERE task_id = ? AND status = 1`, taskID).Scan(&total)
	return total, err
}

func (s *DocumentStore) ListTaskLogs(ctx context.Context, taskID, sinceLogID int64, limit int) ([]document.TaskLogRecord, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, task_id, document_id, stage_type, event_type, log_level, content, detail_json, create_time
		FROM nexus_agent_document_task_log
		WHERE task_id = ? AND status = 1 AND id > ?
		ORDER BY id
		LIMIT ?`, taskID, sinceLogID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTaskLogs(rows)
}

func (s *DocumentStore) ListTaskLogsPage(ctx context.Context, taskID int64, offset, limit int) ([]document.TaskLogRecord, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, task_id, document_id, stage_type, event_type, log_level, content, detail_json, create_time
		FROM nexus_agent_document_task_log
		WHERE task_id = ? AND status = 1
		ORDER BY create_time, id
		LIMIT ? OFFSET ?`, taskID, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTaskLogs(rows)
}

func scanTaskLogs(rows *sql.Rows) ([]document.TaskLogRecord, error) {
	logs := make([]document.TaskLogRecord, 0)
	for rows.Next() {
		var log document.TaskLogRecord
		var content, detail sql.NullString
		var created sql.NullTime
		if err := rows.Scan(&log.ID, &log.TaskID, &log.DocumentID, &log.StageType, &log.EventType, &log.LogLevel, &content, &detail, &created); err != nil {
			return nil, err
		}
		log.Content = content.String
		log.DetailJSON = detail.String
		if created.Valid {
			log.CreateTime = created.Time
		}
		logs = append(logs, log)
	}
	return logs, rows.Err()
}
