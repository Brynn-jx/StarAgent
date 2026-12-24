package mysql

import (
	"context"

	"staragent/server/internal/document"
)

// ConfirmExistingPlan 在用户没有改策略时，确认当前方案。
// 方案表和文档表必须一起成功，所以放在同一个事务里。
func (s *DocumentStore) ConfirmExistingPlan(ctx context.Context, write document.ConfirmPlanWrite) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var locked int64
	if err = tx.QueryRowContext(ctx, "SELECT id FROM nexus_agent_document WHERE id=? AND current_plan_id=? AND parse_status=3 AND index_status<>2 AND status=1 FOR UPDATE", write.DocumentID, write.PlanID).Scan(&locked); err != nil {
		return err
	}

	// 没有操作人时，confirm_user_id 写成 NULL。
	var ConfirmUserID any
	if write.ConfirmUserID > 0 {
		ConfirmUserID = write.ConfirmUserID
	}

	// 把当前方案标成已确认，并记下调整说明、确认人和确认时间。
	_, err = tx.ExecContext(ctx, `
	UPDATE nexus_agent_document_strategy_plan
	SET plan_status=2, adjust_note=?, confirm_user_id=?, confirm_time=NOW(), edit_time=NOW()
	WHERE id=? AND status=1
	`, write.AdjustNote, ConfirmUserID, write.PlanID)
	if err != nil {
		return err
	}

	// 文档策略状态改成已确认。current_plan_id 仍然指向这份原方案。
	_, err = tx.ExecContext(ctx, `
	UPDATE nexus_agent_document
	SET strategy_status=3, current_plan_id=?
	WHERE id=? AND status=1
	`, write.PlanID, write.DocumentID)
	if err != nil {
		return err
	}

	return tx.Commit()
}

// SaveAdjustedPlan 在用户改了策略时，废弃旧方案并写入新方案。
// 旧方案作废、新方案入库、步骤入库、文档改状态，必须放在同一个事务里。
func (s *DocumentStore) SaveAdjustedPlan(ctx context.Context, write document.AdjustedPlanWrite) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var locked int64
	if err = tx.QueryRowContext(ctx, "SELECT id FROM nexus_agent_document WHERE id=? AND current_plan_id=? AND parse_status=3 AND index_status<>2 AND status=1 FOR UPDATE", write.DocumentID, write.OldPlanID).Scan(&locked); err != nil {
		return err
	}

	// 旧方案不再使用，plan_status 改成 4，表示已废弃。
	_, err = tx.ExecContext(ctx, `
		UPDATE nexus_agent_document_strategy_plan
		SET plan_status = 4, edit_time = NOW()
		WHERE id = ? AND status = 1`, write.OldPlanID)
	if err != nil {
		return err
	}

	// 新方案版本号等于这篇文档当前最大版本号加 1。
	var newPlanVersion int
	if err := tx.QueryRowContext(ctx, `
		SELECT COALESCE(MAX(plan_version), 0) + 1
		FROM nexus_agent_document_strategy_plan
		WHERE document_id = ? AND status = 1`, write.DocumentID).Scan(&newPlanVersion); err != nil {
		return err
	}

	// 没有操作人时，confirm_user_id 写成 NULL。
	var confirmUserID any
	if write.ConfirmUserID > 0 {
		confirmUserID = write.ConfirmUserID
	}

	// 插入用户调整后的新方案。plan_source=2 表示用户调整，plan_status=2 表示已确认。
	_, err = tx.ExecContext(ctx, `
		INSERT INTO nexus_agent_document_strategy_plan (
			id, document_id, plan_version, plan_source, plan_status, strategy_count,
			strategy_snapshot, recommend_reason, adjust_note, confirm_user_id, confirm_time,
			status, create_time, edit_time
		) VALUES (?, ?, ?, 2, 2, ?, ?, ?, ?, ?, NOW(), 1, NOW(), NOW())`,
		write.NewPlanID, write.DocumentID, newPlanVersion, len(write.Steps),
		write.StrategySnapshot, write.RecommendReason, nullString(write.AdjustNote), confirmUserID)
	if err != nil {
		return err
	}

	// 新方案的每一步都要单独写入步骤表。步骤 ID 不能复用方案 ID。
	for _, step := range write.Steps {
		stepID, err := s.ids.Next()
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `
			INSERT INTO nexus_agent_document_strategy_step (
				id, plan_id, document_id, step_no, pipeline_type, strategy_type, strategy_role,
				source_type, execute_status, recommend_reason, status, create_time, edit_time
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, NOW(), NOW())`,
			stepID, write.NewPlanID, write.DocumentID, step.StepNo, step.PipelineType, step.StrategyType, step.StrategyRole,
			step.SourceType, step.ExecuteStatus, step.RecommendReason)
		if err != nil {
			return err
		}
	}

	// 文档改成已确认，并把当前方案切换到这份新方案。
	_, err = tx.ExecContext(ctx, `
		UPDATE nexus_agent_document
		SET strategy_status = 3, current_plan_id = ?, edit_time = NOW()
		WHERE id = ? AND status = 1`, write.NewPlanID, write.DocumentID)
	if err != nil {
		return err
	}

	return tx.Commit()
}
