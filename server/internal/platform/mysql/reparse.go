package mysql

import (
	"context"
	"database/sql"
	"fmt"

	"staragent/server/internal/document"
)

// FindRecommendDocument 读取重新推荐需要的解析结果位置和统计。
func (s *DocumentStore) FindRecommendDocument(ctx context.Context, documentID int64) (document.RecommendDocument, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, file_type, parse_status, strategy_status, index_status,
			parse_text_path, char_count, last_parse_task_id, current_plan_id
		FROM nexus_agent_document
		WHERE id = ? AND status = 1`, documentID)
	var doc document.RecommendDocument
	var textPath sql.NullString
	var charCount sql.NullInt64
	var lastParseTaskID, currentPlanID sql.NullInt64
	if err := row.Scan(
		&doc.ID, &doc.FileType, &doc.ParseStatus, &doc.StrategyStatus, &doc.IndexStatus,
		&textPath, &charCount, &lastParseTaskID, &currentPlanID,
	); err != nil {
		return document.RecommendDocument{}, err
	}
	doc.ParseTextPath = textPath.String
	doc.CharCount = int(charCount.Int64)
	doc.LastParseTaskID = lastParseTaskID.Int64
	doc.CurrentPlanID = currentPlanID.Int64
	return doc, nil
}

// ListParseBlocks 读取某次解析任务留下的有效块，供重新推荐还原标题和段落统计。
func (s *DocumentStore) ListParseBlocks(ctx context.Context, documentID, taskID int64) ([]document.ParseBlock, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, block_no, block_type, section_path, canonical_path, page_no, page_range,
			text, table_html, image_caption
		FROM nexus_agent_document_block
		WHERE document_id = ? AND task_id = ? AND status = 1
		ORDER BY block_no, id`, documentID, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	blocks := make([]document.ParseBlock, 0)
	for rows.Next() {
		var block document.ParseBlock
		var section, canonical, pageRange, text, tableHTML, caption sql.NullString
		var pageNo sql.NullInt64
		if err := rows.Scan(
			&block.ID, &block.BlockNo, &block.BlockType, &section, &canonical, &pageNo, &pageRange,
			&text, &tableHTML, &caption,
		); err != nil {
			return nil, err
		}
		block.SectionPath = section.String
		block.CanonicalPath = canonical.String
		block.PageRange = pageRange.String
		block.Text = text.String
		block.TableHTML = tableHTML.String
		block.ImageCaption = caption.String
		if pageNo.Valid {
			value := int(pageNo.Int64)
			block.PageNo = &value
		}
		blocks = append(blocks, block)
	}
	return blocks, rows.Err()
}

// CreateParseRetry 为已有文档新建一次解析任务，并把文档重新标成解析中。
func (s *DocumentStore) CreateParseRetry(ctx context.Context, documentID int64, task document.Task) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if err = lockIdle(ctx, tx, documentID); err != nil {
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
		task.ID, documentID, task.TaskType, task.TaskStatus, task.CurrentStage,
		triggerSource, task.RetryCount,
	)
	if err != nil {
		return err
	}

	_, err = tx.ExecContext(ctx, `
		UPDATE nexus_agent_document
		SET parse_status = 2,
			strategy_status = 1,
			index_status = 1,
			parse_error_msg = NULL,
			current_plan_id = NULL,
			edit_time = NOW()
		WHERE id = ? AND status = 1`, documentID)
	if err != nil {
		return err
	}

	logID, err := s.ids.Next()
	if err != nil {
		return err
	}
	detail := fmt.Sprintf(`{"taskId":"%d"}`, task.ID)
	_, err = tx.ExecContext(ctx, `
		INSERT INTO nexus_agent_document_task_log (
			id, task_id, document_id, stage_type, event_type, log_level,
			operator_type, operator_id, content, detail_json,
			status, create_time, edit_time
		) VALUES (?, ?, ?, 1, 2, 1, ?, ?, ?, ?, 1, NOW(), NOW())`,
		logID, task.ID, documentID, operatorType, operatorID,
		"已重新提交解析任务，等待解析与策略推荐。", detail,
	)
	if err != nil {
		return err
	}
	return tx.Commit()
}
