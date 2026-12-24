package mysql

import (
	"context"
	"database/sql"
	"time"

	"staragent/server/internal/document"
)

// FindDocument 按主键读取解析所需的文档行。不存在时返回 sql.ErrNoRows。
func (s *DocumentStore) FindDocument(ctx context.Context, documentID int64) (document.ParseDocument, error) {
	// 从 nexus_agent_document 读取 id、original_file_name、file_type、mime_type、
	// bucket_name、object_name、parse_status。条件是 id 且 status=1。
	row := s.db.QueryRowContext(ctx, `
		SELECT id, original_file_name, file_type, mime_type, bucket_name, object_name,
			parse_status, strategy_status, index_status, last_parse_task_id, current_plan_id
		FROM nexus_agent_document WHERE id = ? AND status = 1`, documentID)
	var doc document.ParseDocument
	var mime sql.NullString
	var lastParseTaskID, currentPlanID sql.NullInt64
	if err := row.Scan(
		&doc.ID, &doc.OriginalFileName, &doc.FileType, &mime, &doc.BucketName, &doc.ObjectName,
		&doc.ParseStatus, &doc.StrategyStatus, &doc.IndexStatus, &lastParseTaskID, &currentPlanID,
	); err != nil {
		if err == sql.ErrNoRows {
			return document.ParseDocument{}, sql.ErrNoRows
		}
		return document.ParseDocument{}, err
	}
	doc.MimeType = mime.String
	doc.LastParseTaskID = lastParseTaskID.Int64
	doc.CurrentPlanID = currentPlanID.Int64
	return doc, nil
}

// FindTask 按主键读取解析所需的任务行。不存在时返回 sql.ErrNoRows。
func (s *DocumentStore) FindTask(ctx context.Context, taskID int64) (document.ParseTask, error) {
	// 从 nexus_agent_document_task 读取 id、document_id、task_type、task_status、current_stage。
	// 条件是 id 且 status=1。
	row := s.db.QueryRowContext(ctx,
		`SELECT id, document_id, plan_id, source_parse_task_id, task_type, task_status, current_stage,
 COALESCE((SELECT reuse_plan_id FROM nexus_agent_document_revision WHERE upload_task_id=t.id),0)
 FROM nexus_agent_document_task t WHERE id = ? AND status = 1`, taskID)
	var task document.ParseTask
	var planID, sourceParseTaskID sql.NullInt64
	if err := row.Scan(&task.ID, &task.DocumentID, &planID, &sourceParseTaskID, &task.TaskType, &task.TaskStatus, &task.CurrentStage, &task.ReusePlanID); err != nil {
		if err == sql.ErrNoRows {
			return document.ParseTask{}, sql.ErrNoRows
		}
		return document.ParseTask{}, err
	}
	task.PlanID = planID.Int64
	task.SourceParseTaskID = sourceParseTaskID.Int64
	return task, nil
}

// MarkDocumentParsing 把文档解析状态写成解析中。
func (s *DocumentStore) MarkDocumentParsing(ctx context.Context, documentID int64) error {
	// UPDATE nexus_agent_document SET parse_status=2, edit_time=NOW() WHERE id=?。
	_, err := s.db.ExecContext(ctx,
		`UPDATE nexus_agent_document SET parse_status=2, edit_time=NOW() WHERE id=?`, documentID)
	return err
}

// MarkTaskParsing 把任务改成进行中，阶段改成内容解析，并记下开始时间。
func (s *DocumentStore) MarkTaskParsing(ctx context.Context, taskID int64, start time.Time) error {
	// UPDATE nexus_agent_document_task
	// SET task_status=2, current_stage=2, start_time=?, edit_time=NOW() WHERE id=?。
	_, err := s.db.ExecContext(ctx,
		`UPDATE nexus_agent_document_task SET task_status=2, current_stage=2, start_time=?, edit_time=NOW() WHERE id=?`, start, taskID)
	if err != nil {
		return err
	}
	return nil
}

// AppendTaskLog 追加一条任务日志。日志主键用 s.ids.Next() 生成。
func (s *DocumentStore) AppendTaskLog(ctx context.Context, entry document.TaskLog) error {
	// INSERT INTO nexus_agent_document_task_log。
	// operator_id 在 OperatorType 为系统时写 NULL。status 写 1，时间用 NOW()。
	logID, err := s.ids.Next()
	if err != nil {
		return err
	}
	var operatorID any
	if entry.OperatorID > 0 {
		operatorID = entry.OperatorID
	}
	_, err = s.db.ExecContext(ctx,
		`INSERT INTO nexus_agent_document_task_log (id, task_id, document_id, stage_type, event_type, log_level, operator_type, operator_id, content, detail_json, status, create_time, edit_time)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, NOW(), NOW())`,
		logID, entry.TaskID, entry.DocumentID, entry.StageType, entry.EventType, entry.LogLevel, entry.OperatorType, operatorID, entry.Content, entry.DetailJSON)
	return err
}

// MarkDocumentParsed 把文档标成解析成功，并记录解析文本路径、字符数和 token 数。
func (s *DocumentStore) MarkDocumentParsed(ctx context.Context, documentID, taskID int64, textPath string, charCount, tokenCount int) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE nexus_agent_document
		SET parse_status = 3,
			parse_text_path = ?,
			char_count = ?,
			token_count = ?,
			parse_error_msg = NULL,
			last_parse_task_id = ?,
			edit_time = NOW()
		WHERE id = ?`,
		textPath, charCount, tokenCount, taskID, documentID)
	return err
}

// MarkDocumentFailed 把文档标成解析失败，并保存失败原因。
func (s *DocumentStore) MarkDocumentFailed(ctx context.Context, documentID int64, message string) error {
	// UPDATE nexus_agent_document
	// SET parse_status=4, parse_error_msg=?, edit_time=NOW() WHERE id=?。
	_, err := s.db.ExecContext(ctx,
		`UPDATE nexus_agent_document SET parse_status=4, parse_error_msg=?, edit_time=NOW() WHERE id=?`, message, documentID)
	return err
}

// MarkTaskFailed 把任务标成失败，并记录结束时间、耗时和错误信息。
func (s *DocumentStore) MarkTaskFailed(ctx context.Context, taskID int64, stage int, start time.Time, message string) error {
	// finish_time 用当前时间。cost_millis 用 finish_time 减去 start。
	// UPDATE nexus_agent_document_task
	// SET task_status=4, current_stage=?, finish_time=?, cost_millis=?, error_msg=?, edit_time=NOW()
	// WHERE id=?。
	finish := time.Now()
	_, err := s.db.ExecContext(ctx,
		`UPDATE nexus_agent_document_task SET task_status=4, current_stage=?, finish_time=?, cost_millis=?, error_msg=?, edit_time=NOW() WHERE id=?`,
		stage, finish, finish.Sub(start).Milliseconds(), message, taskID)
	return err
}

// MarkTaskStage 只更新任务当前阶段。
// 解析完成后会进入策略推荐；用户确认策略后会进入策略确认。
func (s *DocumentStore) MarkTaskStage(ctx context.Context, taskID int64, stage int) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE nexus_agent_document_task SET current_stage=?, edit_time=NOW() WHERE id=?`, stage, taskID)
	return err
}

// MarkTaskSucceeded 把任务标成成功，并记录结束时间和耗时。
func (s *DocumentStore) MarkTaskSucceeded(ctx context.Context, taskID int64, stage int, start time.Time) error {
	finish := time.Now()
	_, err := s.db.ExecContext(ctx, `
		UPDATE nexus_agent_document_task
		SET task_status=3, current_stage=?, finish_time=?, cost_millis=?, error_msg=NULL, edit_time=NOW()
		WHERE id=?`,
		stage, finish, finish.Sub(start).Milliseconds(), taskID)
	return err
}
