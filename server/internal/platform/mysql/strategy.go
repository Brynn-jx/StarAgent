package mysql

import (
	"context"
	"database/sql"

	"staragent/server/internal/document"
)

// ReplaceParseBlocks 用当前任务的解析块替换旧块。
func (s *DocumentStore) ReplaceParseBlocks(ctx context.Context, documentID, taskID int64, blocks []document.ParseBlock) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `DELETE FROM nexus_agent_document_block WHERE task_id = ?`, taskID); err != nil {
		return err
	}

	idByBlockNo := make(map[int]int64, len(blocks))
	for _, block := range blocks {
		blockID, err := s.ids.Next()
		if err != nil {
			return err
		}
		idByBlockNo[block.BlockNo] = blockID
	}
	for _, block := range blocks {
		var parentID any
		if block.ParentBlockNo != nil {
			if id, ok := idByBlockNo[*block.ParentBlockNo]; ok {
				parentID = id
			}
		}
		var pageNo any
		if block.PageNo != nil {
			pageNo = *block.PageNo
		}
		_, err := tx.ExecContext(ctx, `
			INSERT INTO nexus_agent_document_block (
				id, document_id, task_id, block_no, block_type, parent_block_id,
				section_path, canonical_path, page_no, page_range, bbox_json,
				text, content_with_weight, table_html, image_caption, metadata_json,
				status, create_time, edit_time
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, NOW(), NOW())`,
			idByBlockNo[block.BlockNo], documentID, taskID, block.BlockNo, block.BlockType, parentID,
			nullString(block.SectionPath), nullString(block.CanonicalPath), pageNo, nullString(block.PageRange), nullString(block.BboxJSON),
			nullString(block.Text), nullString(block.ContentWithWeight), nullString(block.TableHTML), nullString(block.ImageCaption), nullString(block.MetadataJSON),
		)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

// SaveRecommendedPlan 写入系统推荐方案，并把文档标成已推荐。
func (s *DocumentStore) SaveRecommendedPlan(ctx context.Context, plan document.StrategyPlan) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var currentPlanID sql.NullInt64
	if err := tx.QueryRowContext(ctx, `
		SELECT current_plan_id
		FROM nexus_agent_document
		WHERE id = ? AND status = 1 AND parse_status=3 AND index_status<>2 AND last_parse_task_id=? FOR UPDATE`, plan.DocumentID, plan.ParseTaskID).Scan(&currentPlanID); err != nil {
		return err
	}
	if currentPlanID.Valid && currentPlanID.Int64 > 0 && currentPlanID.Int64 != plan.ID {
		if _, err := tx.ExecContext(ctx, `
			UPDATE nexus_agent_document_strategy_plan
			SET plan_status = 4, edit_time = NOW()
			WHERE id = ? AND status = 1`, currentPlanID.Int64); err != nil {
			return err
		}
	}

	var version int
	if err := tx.QueryRowContext(ctx, `
		SELECT COALESCE(MAX(plan_version), 0) + 1
		FROM nexus_agent_document_strategy_plan
		WHERE document_id = ? AND status = 1`, plan.DocumentID).Scan(&version); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO nexus_agent_document_strategy_plan (
			id, document_id, plan_version, plan_source, plan_status, strategy_count,
			strategy_snapshot, recommend_reason, status, create_time, edit_time
		) VALUES (?, ?, ?, 1, 1, ?, ?, ?, 1, NOW(), NOW())`,
		plan.ID, plan.DocumentID, version, len(plan.Steps), plan.StrategySnapshot, plan.RecommendReason,
	)
	if err != nil {
		return err
	}
	for _, step := range plan.Steps {
		stepID, err := s.ids.Next()
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `
			INSERT INTO nexus_agent_document_strategy_step (
				id, plan_id, document_id, step_no, pipeline_type, strategy_type, strategy_role,
				source_type, execute_status, recommend_reason, status, create_time, edit_time
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, NOW(), NOW())`,
			stepID, plan.ID, plan.DocumentID, step.StepNo, step.PipelineType, step.StrategyType, step.StrategyRole,
			step.SourceType, step.ExecuteStatus, step.RecommendReason,
		)
		if err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `
		UPDATE nexus_agent_document
		SET strategy_status = 2,
			index_status = 1,
			current_plan_id = ?,
			structure_level = ?,
			content_quality_level = ?,
			edit_time = NOW()
		WHERE id = ?`,
		plan.ID, plan.StructureLevel, plan.ContentQualityLevel, plan.DocumentID)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// FindStrategyDocument 读取确认策略和方案查询需要的文档字段。
// 这里会拿到解析状态、策略状态和当前方案 ID。
func (s *DocumentStore) FindStrategyDocument(ctx context.Context, documentID int64) (document.StrategyDocument, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, document_name, parse_status, strategy_status, index_status, parse_error_msg, current_plan_id
		FROM nexus_agent_document
		WHERE id = ? AND status = 1`, documentID)
	var doc document.StrategyDocument
	var parseError sql.NullString
	var planID sql.NullInt64
	if err := row.Scan(&doc.ID, &doc.Name, &doc.ParseStatus, &doc.StrategyStatus, &doc.IndexStatus, &parseError, &planID); err != nil {
		return document.StrategyDocument{}, err
	}
	doc.ParseErrorMsg = parseError.String
	doc.CurrentPlanID = planID.Int64
	return doc, nil
}

// FindStrategyPlan 按方案 ID 读取方案表中的一行。
// 确认策略时用它核对基础方案，保存新方案后再用它读出版本号。
func (s *DocumentStore) FindStrategyPlan(ctx context.Context, planID int64) (document.StrategyPlanRecord, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, document_id, plan_version, plan_source, plan_status, strategy_snapshot, recommend_reason, status
		FROM nexus_agent_document_strategy_plan
		WHERE id = ?`, planID)
	var plan document.StrategyPlanRecord
	var snapshot, reason sql.NullString
	if err := row.Scan(&plan.ID, &plan.DocumentID, &plan.PlanVersion, &plan.PlanSource, &plan.PlanStatus, &snapshot, &reason, &plan.Status); err != nil {
		return document.StrategyPlanRecord{}, err
	}
	plan.StrategySnapshot = snapshot.String
	plan.RecommendReason = reason.String
	return plan, nil
}

// ListStrategySteps 读取某份方案下全部有效步骤。
// 确认策略时用它比较原推荐步骤和用户最终选择。
func (s *DocumentStore) ListStrategySteps(ctx context.Context, planID int64) ([]document.StrategyStepRecord, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, plan_id, pipeline_type, step_no, strategy_type, strategy_role, source_type, execute_status, recommend_reason
		FROM nexus_agent_document_strategy_step
		WHERE plan_id = ? AND status = 1
		ORDER BY pipeline_type, step_no, id`, planID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	steps := make([]document.StrategyStepRecord, 0)
	for rows.Next() {
		var step document.StrategyStepRecord
		var reason sql.NullString
		if err := rows.Scan(&step.ID, &step.PlanID, &step.PipelineType, &step.StepNo, &step.StrategyType, &step.StrategyRole, &step.SourceType, &step.ExecuteStatus, &reason); err != nil {
			return nil, err
		}
		step.RecommendReason = reason.String
		steps = append(steps, step)
	}
	return steps, rows.Err()
}

func nullString(value string) any {
	if value == "" {
		return nil
	}
	return value
}
