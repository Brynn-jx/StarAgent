package mysql

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"staragent/server/internal/document"
)

// FindIndexDocument 读取提交构建和查看切块需要的文档字段。
func (s *DocumentStore) FindIndexDocument(ctx context.Context, documentID int64) (document.IndexDocument, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, knowledge_base_id, parse_status, strategy_status, index_status, last_parse_task_id, last_index_task_id, current_plan_id
		FROM nexus_agent_document
		WHERE id = ? AND status = 1`, documentID)
	var doc document.IndexDocument
	var lastParseTaskID, lastIndexTaskID, currentPlanID sql.NullInt64
	if err := row.Scan(
		&doc.ID, &doc.KnowledgeBaseID, &doc.ParseStatus, &doc.StrategyStatus, &doc.IndexStatus,
		&lastParseTaskID, &lastIndexTaskID, &currentPlanID,
	); err != nil {
		return document.IndexDocument{}, err
	}
	doc.LastParseTaskID = lastParseTaskID.Int64
	doc.LastIndexTaskID = lastIndexTaskID.Int64
	doc.CurrentPlanID = currentPlanID.Int64
	return doc, nil
}

// CountRunningIndexTasks 统计这篇文档尚未结束的构建任务。
func (s *DocumentStore) CountRunningIndexTasks(ctx context.Context, documentID int64) (int, error) {
	var count int
	err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM nexus_agent_document_task
		WHERE document_id = ? AND task_type = 2 AND task_status IN (1, 2) AND status = 1`, documentID).Scan(&count)
	return count, err
}

// FindLatestIndexTask 读取这篇文档最新的一条构建任务。
func (s *DocumentStore) FindLatestIndexTask(ctx context.Context, documentID int64) (document.IndexTask, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, document_id, plan_id, source_parse_task_id, task_type, task_status, current_stage,
			start_time, finish_time, cost_millis, error_code, error_msg
		FROM nexus_agent_document_task
		WHERE document_id = ? AND task_type = 2 AND status = 1
		ORDER BY id DESC
		LIMIT 1`, documentID)
	return scanIndexTask(row)
}

// FindIndexTask 按任务 ID 读取构建任务。
func (s *DocumentStore) FindIndexTask(ctx context.Context, taskID int64) (document.IndexTask, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, document_id, plan_id, source_parse_task_id, task_type, task_status, current_stage,
			start_time, finish_time, cost_millis, error_code, error_msg
		FROM nexus_agent_document_task
		WHERE id = ? AND status = 1`, taskID)
	return scanIndexTask(row)
}

func scanIndexTask(row *sql.Row) (document.IndexTask, error) {
	var task document.IndexTask
	var planID, sourceParseTaskID, costMillis sql.NullInt64
	var startTime, finishTime sql.NullTime
	var errorCode, errorMsg sql.NullString
	if err := row.Scan(
		&task.ID, &task.DocumentID, &planID, &sourceParseTaskID, &task.TaskType, &task.TaskStatus, &task.CurrentStage,
		&startTime, &finishTime, &costMillis, &errorCode, &errorMsg,
	); err != nil {
		return document.IndexTask{}, err
	}
	task.PlanID = planID.Int64
	task.SourceParseTaskID = sourceParseTaskID.Int64
	task.CostMillis = costMillis.Int64
	task.ErrorCode = errorCode.String
	task.ErrorMsg = errorMsg.String
	if startTime.Valid {
		task.StartTime = startTime.Time
	}
	if finishTime.Valid {
		task.FinishTime = finishTime.Time
	}
	return task, nil
}

// CreateIndexBuild 锁住文档后检查并创建构建任务，并把文档改成构建中。
func (s *DocumentStore) CreateIndexBuild(ctx context.Context, write document.IndexBuildWrite) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var lockedID int64
	if err := tx.QueryRowContext(ctx, `
		SELECT id
		FROM nexus_agent_document
		WHERE id = ? AND status = 1 AND parse_status=3 AND strategy_status=3 AND last_parse_task_id=? AND current_plan_id=?
 FOR UPDATE`, write.DocumentID, write.SourceParseTaskID, write.PlanID).Scan(&lockedID); err != nil {
		return err
	}
	var running int
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM nexus_agent_document_task
		WHERE document_id = ? AND task_type = 2 AND task_status IN (1, 2) AND status = 1`, write.DocumentID).Scan(&running); err != nil {
		return err
	}
	if running > 0 {
		return document.ErrIndexTaskRunning
	}

	triggerSource := 1
	operatorType := 1
	var operatorID any
	if write.OperatorID > 0 {
		triggerSource = 2
		operatorType = 2
		operatorID = write.OperatorID
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO nexus_agent_document_task (
			id, document_id, plan_id, source_parse_task_id, task_type, task_status, current_stage,
			trigger_source, strategy_snapshot, retry_count, status, create_time, edit_time
		) VALUES (?, ?, ?, ?, 2, 1, 5, ?, ?, 0, 1, NOW(), NOW())`,
		write.TaskID, write.DocumentID, write.PlanID, write.SourceParseTaskID,
		triggerSource, nullString(write.StrategySnapshot),
	)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `
		UPDATE nexus_agent_document
		SET index_status = 2, edit_time = NOW()
		WHERE id = ? AND status = 1`, write.DocumentID)
	if err != nil {
		return err
	}
	logID, err := s.ids.Next()
	if err != nil {
		return err
	}
	detail := fmt.Sprintf(`{"planId":"%d","strategySnapshot":%q,"sourceParseTaskId":"%d"}`, write.PlanID, write.StrategySnapshot, write.SourceParseTaskID)
	_, err = tx.ExecContext(ctx, `
		INSERT INTO nexus_agent_document_task_log (
			id, task_id, document_id, stage_type, event_type, log_level,
			operator_type, operator_id, content, detail_json,
			status, create_time, edit_time
		) VALUES (?, ?, ?, 5, 1, 1, ?, ?, ?, ?, 1, NOW(), NOW())`,
		logID, write.TaskID, write.DocumentID, operatorType, operatorID,
		"索引构建任务已创建，等待异步执行。", detail,
	)
	if err != nil {
		return err
	}
	if err = enqueueCleanup(ctx, tx, write.DocumentID); err != nil {
		return err
	}
	return tx.Commit()
}

// MarkIndexSubmitFailed 在 Kafka 投递失败后，把构建任务和文档标成失败。
func (s *DocumentStore) MarkIndexSubmitFailed(ctx context.Context, documentID, taskID int64, message string) error {
	finish := time.Now()
	_, err := s.db.ExecContext(ctx, `UPDATE nexus_agent_document d JOIN nexus_agent_document_task t ON t.document_id=d.id
 SET t.task_status=4,t.current_stage=5,t.finish_time=?,t.cost_millis=0,t.error_code='INDEX_BUILD_SUBMIT_FAILED',
 t.error_msg=?,t.edit_time=NOW(),d.index_status=4,d.edit_time=NOW()
 WHERE d.id=? AND t.id=? AND t.task_status=1 AND t.status=1`, finish, message, documentID, taskID)
	return err
}

// MarkIndexBuilding 把构建任务改成进行中，并记下开始时间。
func (s *DocumentStore) MarkIndexBuilding(ctx context.Context, documentID, taskID int64, start time.Time) error {
	if _, err := s.db.ExecContext(ctx, `
		UPDATE nexus_agent_document_task
		SET task_status = 2, current_stage = 5, start_time = ?, edit_time = NOW()
		WHERE id = ? AND status = 1`, start, taskID); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `
		UPDATE nexus_agent_document
		SET index_status = 2, edit_time = NOW()
		WHERE id = ? AND status = 1`, documentID)
	return err
}

// UpdateStepExecuteStatus 更新某份方案下全部步骤的执行状态。
func (s *DocumentStore) UpdateStepExecuteStatus(ctx context.Context, planID int64, status int) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE nexus_agent_document_strategy_step
		SET execute_status = ?, edit_time = NOW()
		WHERE plan_id = ? AND status = 1`, status, planID)
	return err
}

// Publish commits the complete manifest, task state and serving pointer together.
func (s *DocumentStore) Publish(ctx context.Context, p document.Publication) error {
	documentID, taskID, planID, start := p.Doc.ID, p.TaskID, p.PlanID, p.Start
	parents, chunks := p.Parents, p.Chunks
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var id int64
	if err = tx.QueryRowContext(ctx, `SELECT id FROM nexus_agent_document
 WHERE id=? AND status=1 AND current_plan_id=? AND last_parse_task_id=? AND COALESCE(last_index_task_id,0)=? FOR UPDATE`,
		documentID, planID, p.Doc.LastParseTaskID, p.Doc.LastIndexTaskID).Scan(&id); err != nil {
		return err
	}
	if err = tx.QueryRowContext(ctx, `SELECT id FROM nexus_agent_document_task
 WHERE id=? AND document_id=? AND source_parse_task_id=? AND plan_id=? AND task_status=2 AND status=1 FOR UPDATE`,
		taskID, documentID, p.Doc.LastParseTaskID, planID).Scan(&id); err != nil {
		return err
	}
	for _, a := range p.New {
		var vector any
		if a.Vector != nil {
			v, e := json.Marshal(a.Vector)
			if e != nil {
				return e
			}
			vector = string(v)
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO nexus_agent_chunk_asset(document_id,asset_id,embedding) VALUES(?,?,?)", documentID, a.ID, vector); err != nil {
			return err
		}
	}
	for _, parent := range parents {
		positions, err := json.Marshal(parent.SeedPositions)
		if err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO nexus_agent_parent_split
 (document_id,task_id,parent_id,split_key,seed_positions,reused) VALUES(?,?,?,?,?,?)`,
			documentID, taskID, parent.ID, parent.SplitKey, string(positions), parent.Reused); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `
			INSERT INTO nexus_agent_document_parent_block (
				id, document_id, task_id, plan_id, parent_no, source_type, section_path, canonical_path,
				parent_text, char_count, token_count, child_count, start_chunk_no, end_chunk_no,
				page_range, source_block_ids, status, create_time, edit_time
			) VALUES (?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, NOW(), NOW())`,
			parent.ID, documentID, taskID, planID, parent.ParentNo,
			nullString(parent.SectionPath), nullString(parent.CanonicalPath), parent.Text,
			parent.CharCount, parent.TokenCount, parent.ChildCount, parent.StartChunkNo, parent.EndChunkNo,
			nullString(parent.PageRange), nullString(parent.SourceBlockIDs),
		)
		if err != nil {
			return err
		}
	}
	for _, chunk := range chunks {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO nexus_agent_document_chunk (
				id, document_id, task_id, plan_id, parent_block_id, chunk_no, source_type,
				section_path, canonical_path, chunk_text, content_with_weight, chunk_type,
				char_count, token_count, vector_status, vector_store_type, vector_id,page_range,
				source_block_ids, status, create_time, edit_time
			) VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, 'TEXT', ?, ?, ?, 2, ?,?, ?, 1, NOW(), NOW())`,
			chunk.ID, documentID, taskID, planID, chunk.ParentBlockID, chunk.ChunkNo,
			nullString(chunk.SectionPath), nullString(chunk.CanonicalPath), chunk.Text, chunk.ContentWithWeight,
			chunk.CharCount, chunk.TokenCount, chunk.VectorStatus, chunk.AssetID, nullString(chunk.PageRange), nullString(chunk.SourceBlockIDs),
		)
		if err != nil {
			return err
		}
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO nexus_agent_index_release
 (document_id,task_id,revision_no,namespace,added,removed,reused,embedded)
 SELECT ?,?,COALESCE(MAX(revision_no),0),?,?,?,?,? FROM nexus_agent_document_revision WHERE document_id=?`,
		documentID, taskID, p.Namespace, p.Stats.Added, p.Stats.Removed, p.Stats.Reused, p.Stats.Embedded, documentID); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE nexus_agent_document_strategy_step SET execute_status=3,edit_time=NOW() WHERE plan_id=? AND status=1", planID); err != nil {
		return err
	}
	finish := time.Now()
	if _, err := tx.ExecContext(ctx, `
		UPDATE nexus_agent_document_strategy_plan
		SET plan_status = 3, edit_time = NOW()
		WHERE id = ? AND status = 1`, planID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE nexus_agent_document
		SET index_status = 3, last_index_task_id = ?, edit_time = NOW()
		WHERE id = ? AND status = 1`, taskID, documentID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE nexus_agent_document_task
		SET task_status = 3, current_stage = 8, finish_time = ?, cost_millis = ?, error_msg = NULL, edit_time = NOW()
		WHERE id = ? AND status = 1`, finish, finish.Sub(start).Milliseconds(), taskID); err != nil {
		return err
	}
	return tx.Commit()
}

// MarkIndexFailed 把构建任务和文档标成失败。
func (s *DocumentStore) MarkIndexFailed(ctx context.Context, documentID, taskID int64, stage int, start time.Time, message string) error {
	finish := time.Now()
	_, err := s.db.ExecContext(ctx, `UPDATE nexus_agent_document d JOIN nexus_agent_document_task t ON t.document_id=d.id
 SET t.task_status=4,t.current_stage=?,t.finish_time=?,t.cost_millis=?,t.error_msg=?,t.edit_time=NOW(),d.index_status=4,d.edit_time=NOW()
 WHERE d.id=? AND t.id=? AND t.task_status IN (1,2) AND t.status=1`, stage, finish, finish.Sub(start).Milliseconds(), message, documentID, taskID)
	return err
}

// CountIndexChunks 统计某次构建任务下的子块数量。
func (s *DocumentStore) CountIndexChunks(ctx context.Context, documentID, taskID int64) (int64, error) {
	var total int64
	err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM nexus_agent_document_chunk
		WHERE document_id = ? AND task_id = ? AND status = 1`, documentID, taskID).Scan(&total)
	return total, err
}

// CountIndexParents 统计某次构建任务下的父块数量。
func (s *DocumentStore) CountIndexParents(ctx context.Context, documentID, taskID int64) (int64, error) {
	var total int64
	err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM nexus_agent_document_parent_block
		WHERE document_id = ? AND task_id = ? AND status = 1`, documentID, taskID).Scan(&total)
	return total, err
}

// ListIndexChunks 分页读取某次构建任务下的子块。
func (s *DocumentStore) ListIndexChunks(ctx context.Context, documentID, taskID int64, offset, limit int) ([]document.ChunkRecord, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT c.id, c.parent_block_id, p.parent_no, p.child_count, p.start_chunk_no, p.end_chunk_no,
			c.chunk_no, c.section_path, c.source_type, c.char_count, c.token_count, c.vector_status,
			c.page_no, c.page_range, c.bbox_json, c.source_block_ids, c.content_with_weight,
			c.chunk_type, c.title, c.keywords, c.questions, c.chunk_text
		FROM nexus_agent_document_chunk c
		LEFT JOIN nexus_agent_document_parent_block p ON p.id = c.parent_block_id AND p.status = 1
		WHERE c.document_id = ? AND c.task_id = ? AND c.status = 1
		ORDER BY c.chunk_no, c.id
		LIMIT ? OFFSET ?`, documentID, taskID, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanChunkRecords(rows)
}

// FindIndexChunk 读取一个子块。
func (s *DocumentStore) FindIndexChunk(ctx context.Context, documentID, taskID, chunkID int64) (document.ChunkRecord, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT c.id, c.parent_block_id, p.parent_no, p.child_count, p.start_chunk_no, p.end_chunk_no,
			c.chunk_no, c.section_path, c.source_type, c.char_count, c.token_count, c.vector_status,
			c.page_no, c.page_range, c.bbox_json, c.source_block_ids, c.content_with_weight,
			c.chunk_type, c.title, c.keywords, c.questions, c.chunk_text
		FROM nexus_agent_document_chunk c
		LEFT JOIN nexus_agent_document_parent_block p ON p.id = c.parent_block_id AND p.status = 1
		WHERE c.id = ? AND c.document_id = ? AND c.task_id = ? AND c.status = 1`, chunkID, documentID, taskID)
	return scanChunkRecord(row)
}

// FindParentBlock 读取一个父块。
func (s *DocumentStore) FindParentBlock(ctx context.Context, documentID, taskID, parentBlockID int64) (document.ParentBlockRecord, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, parent_no, section_path, source_type, char_count, token_count, child_count,
			start_chunk_no, end_chunk_no, page_range, source_block_ids, parent_text
		FROM nexus_agent_document_parent_block
		WHERE id = ? AND document_id = ? AND task_id = ? AND status = 1`, parentBlockID, documentID, taskID)
	var parent document.ParentBlockRecord
	var section, pageRange, sourceIDs, text sql.NullString
	var startChunk, endChunk sql.NullInt64
	if err := row.Scan(
		&parent.ID, &parent.ParentNo, &section, &parent.SourceType, &parent.CharCount, &parent.TokenCount, &parent.ChildCount,
		&startChunk, &endChunk, &pageRange, &sourceIDs, &text,
	); err != nil {
		return document.ParentBlockRecord{}, err
	}
	parent.SectionPath = section.String
	parent.PageRange = pageRange.String
	parent.SourceBlockIDs = sourceIDs.String
	parent.Text = text.String
	parent.StartChunkNo = int(startChunk.Int64)
	parent.EndChunkNo = int(endChunk.Int64)
	return parent, nil
}

// ListSiblingChunks 读取同一父块下的全部子块。
func (s *DocumentStore) ListSiblingChunks(ctx context.Context, documentID, taskID, parentBlockID int64) ([]document.ChunkRecord, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT c.id, c.parent_block_id, p.parent_no, p.child_count, p.start_chunk_no, p.end_chunk_no,
			c.chunk_no, c.section_path, c.source_type, c.char_count, c.token_count, c.vector_status,
			c.page_no, c.page_range, c.bbox_json, c.source_block_ids, c.content_with_weight,
			c.chunk_type, c.title, c.keywords, c.questions, c.chunk_text
		FROM nexus_agent_document_chunk c
		LEFT JOIN nexus_agent_document_parent_block p ON p.id = c.parent_block_id AND p.status = 1
		WHERE c.document_id = ? AND c.task_id = ? AND c.parent_block_id = ? AND c.status = 1
		ORDER BY c.chunk_no, c.id`, documentID, taskID, parentBlockID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanChunkRecords(rows)
}

func scanChunkRecords(rows *sql.Rows) ([]document.ChunkRecord, error) {
	records := make([]document.ChunkRecord, 0)
	for rows.Next() {
		record, err := scanChunkRow(rows)
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	return records, rows.Err()
}

type chunkScanner interface {
	Scan(dest ...any) error
}

func scanChunkRecord(row *sql.Row) (document.ChunkRecord, error) {
	return scanChunkRow(row)
}

func scanChunkRow(scanner chunkScanner) (document.ChunkRecord, error) {
	var chunk document.ChunkRecord
	var parentNo, childCount, startChunk, endChunk, pageNo sql.NullInt64
	var section, pageRange, bbox, sourceIDs, weighted, chunkType, title, keywords, questions, text sql.NullString
	if err := scanner.Scan(
		&chunk.ID, &chunk.ParentBlockID, &parentNo, &childCount, &startChunk, &endChunk,
		&chunk.ChunkNo, &section, &chunk.SourceType, &chunk.CharCount, &chunk.TokenCount, &chunk.VectorStatus,
		&pageNo, &pageRange, &bbox, &sourceIDs, &weighted, &chunkType, &title, &keywords, &questions, &text,
	); err != nil {
		return document.ChunkRecord{}, err
	}
	chunk.ParentBlockNo = int(parentNo.Int64)
	chunk.ParentChildCount = int(childCount.Int64)
	chunk.ParentStartChunkNo = int(startChunk.Int64)
	chunk.ParentEndChunkNo = int(endChunk.Int64)
	chunk.SectionPath = section.String
	chunk.PageRange = pageRange.String
	chunk.BboxJSON = bbox.String
	chunk.SourceBlockIDs = sourceIDs.String
	chunk.ContentWithWeight = weighted.String
	chunk.ChunkType = chunkType.String
	chunk.Title = title.String
	chunk.Keywords = keywords.String
	chunk.Questions = questions.String
	chunk.Text = text.String
	if pageNo.Valid {
		value := int(pageNo.Int64)
		chunk.PageNo = &value
	}
	return chunk, nil
}
