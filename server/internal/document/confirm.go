package document

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"
	"strings"
)

// 策略状态，写入 nexus_agent_document.strategy_status。
const (
	StrategyStatusConfirmed = 3 // 用户已经确认最终方案。
)

// 任务阶段，写入 nexus_agent_document_task.current_stage。
const (
	TaskStageStrategyConfirm = 4 // 用户确认策略后，解析任务进入策略确认。
)

// 方案状态，写入 nexus_agent_document_strategy_plan.plan_status。
const (
	PlanStatusConfirmed = 2 // 方案已确认，可以拿去构建索引。
	PlanStatusDiscarded = 4 // 用户改过策略后，旧方案作废。
)

// 方案来源，写入 nexus_agent_document_strategy_plan.plan_source。
const (
	PlanSourceUserAdjust = 2 // 用户调整后生成的新方案。
)

// 步骤来源，写入 nexus_agent_document_strategy_step.source_type。
const (
	StrategySourceUserAdd  = 2 // 用户新加的策略。
	StrategySourceUserKeep = 3 // 用户保留的推荐策略。
)

// 日志事件，写入 nexus_agent_document_task_log.event_type。
const (
	LogEventUserAdjust  = 5 // 用户调整了推荐策略。
	LogEventUserConfirm = 6 // 用户确认了最终方案。
)

// 操作人类型，写入 nexus_agent_document_task_log.operator_type。
const (
	OperatorTypeUser = 2 // 确认策略由页面上的用户触发。
)

// StrategyConfirmRequest 是确认策略时服务层收到的请求。
type StrategyConfirmRequest struct {
	DocumentID  int64
	BasePlanID  int64
	AdjustNote  string
	OperatorID  int64
	ParentSteps []StrategyConfirmStep
	ChildSteps  []StrategyConfirmStep
}

// StrategyConfirmStep 是用户提交的一步策略。
type StrategyConfirmStep struct {
	StepNo       int
	StrategyType int
}

// StrategyConfirmResult 是确认成功后返回给前端的数据。
// documentId 和 planId 必须是字符串，避免雪花 ID 在浏览器里被四舍五入。
type StrategyConfirmResult struct {
	DocumentID         string             `json:"documentId"`
	PlanID             string             `json:"planId"`
	PlanVersion        int                `json:"planVersion"`
	StrategyStatus     int                `json:"strategyStatus"`
	StrategyStatusName string             `json:"strategyStatusName"`
	Normalized         bool               `json:"normalized"`
	ParentPipeline     StrategyPipelineVO `json:"parentPipeline"`
	ChildPipeline      StrategyPipelineVO `json:"childPipeline"`
}

// ConfirmPlanWrite 是“用户没有改策略”时要写回数据库的内容。
type ConfirmPlanWrite struct {
	DocumentID    int64
	PlanID        int64
	AdjustNote    string
	ConfirmUserID int64
}

// AdjustedPlanWrite 是“用户改了策略”时要写入的新方案。
type AdjustedPlanWrite struct {
	OldPlanID        int64
	NewPlanID        int64
	DocumentID       int64
	AdjustNote       string
	ConfirmUserID    int64
	RecommendReason  string
	StrategySnapshot string
	Steps            []StrategyStep
}

// ConfirmStrategy 确认文档当前的策略方案。
// 这一步只锁定方案，不切块，也不构建索引。
// 这里调用的数据库方法都已经写在 platform/mysql 里：
// FindStrategyDocument、FindStrategyPlan、ListStrategySteps 在 strategy.go；
// ConfirmExistingPlan、SaveAdjustedPlan 在 confirm.go；
// FindLatestParseTask 在 query.go；MarkTaskStage、AppendTaskLog 在 parse.go。
func (s *Service) ConfirmStrategy(ctx context.Context, req StrategyConfirmRequest) (StrategyConfirmResult, error) {
	// 先拦住明显不合法的请求，避免后面拿空 ID 去查库。
	if req.DocumentID <= 0 {
		return StrategyConfirmResult{}, &QueryError{Code: 20001, Message: "文档不存在"}
	}
	if req.BasePlanID <= 0 {
		return StrategyConfirmResult{}, &QueryError{Code: 20005, Message: "当前文档的基础方案不存在或已切换。"}
	}
	if len(req.ParentSteps) == 0 {
		return StrategyConfirmResult{}, &QueryError{Code: 20006, Message: "父块流水线不能为空。"}
	}
	if len(req.ChildSteps) == 0 {
		return StrategyConfirmResult{}, &QueryError{Code: 20006, Message: "子块流水线不能为空。"}
	}

	// 读文档当前状态。确认策略前，文档必须已经解析成功。
	doc, err := s.Records.FindStrategyDocument(ctx, req.DocumentID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return StrategyConfirmResult{}, &QueryError{Code: 20001, Message: "文档不存在"}
		}
		return StrategyConfirmResult{}, err
	}
	if doc.ParseStatus != ParseStatusSuccess {
		return StrategyConfirmResult{}, &QueryError{Code: 20004, Message: "当前文档还未完成解析，不能确认策略。"}
	}
	// 前端带来的 basePlanId 必须就是文档当前方案，防止确认到过期方案。
	if doc.CurrentPlanID != req.BasePlanID {
		return StrategyConfirmResult{}, &QueryError{Code: 20005, Message: "当前文档的基础方案不存在或已切换。"}
	}

	// 读出当前方案本身，并确认它属于这篇文档、而且仍然有效。
	basePlan, err := s.Records.FindStrategyPlan(ctx, req.BasePlanID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return StrategyConfirmResult{}, &QueryError{Code: 20005, Message: "策略方案不存在"}
		}
		return StrategyConfirmResult{}, err
	}
	if basePlan.Status != 1 || basePlan.DocumentID != doc.ID {
		return StrategyConfirmResult{}, &QueryError{Code: 20005, Message: "策略方案不存在"}
	}

	// 读出这份方案原来的父块、子块步骤，后面要拿来和用户提交的结果比较。
	baseSteps, err := s.Records.ListStrategySteps(ctx, basePlan.ID)
	if err != nil {
		return StrategyConfirmResult{}, err
	}

	// 整理用户提交的步骤：去掉无效类型和重复项，再重新编号。
	normalizedSteps := normalizeConfirmSteps(req.ParentSteps, req.ChildSteps, baseSteps)
	normalizedParentTypes := pipelineStrategyTypes(normalizedSteps, pipelineParent)
	normalizedChildTypes := pipelineStrategyTypes(normalizedSteps, pipelineChild)
	if len(normalizedParentTypes) == 0 {
		return StrategyConfirmResult{}, &QueryError{Code: 20006, Message: "父块流水线不能为空。"}
	}
	if len(normalizedChildTypes) == 0 {
		return StrategyConfirmResult{}, &QueryError{Code: 20006, Message: "子块流水线不能为空。"}
	}

	// changed 表示最终策略和原推荐方案不同。
	// normalized 表示系统改写过用户提交的内容，例如去掉了重复策略。
	baseParentTypes := pipelineStrategyTypes(recordsToSteps(baseSteps), pipelineParent)
	baseChildTypes := pipelineStrategyTypes(recordsToSteps(baseSteps), pipelineChild)
	changed := !sameStrategyTypes(baseParentTypes, normalizedParentTypes) || !sameStrategyTypes(baseChildTypes, normalizedChildTypes)
	normalized := !sameStrategyTypes(distinctStrategyTypes(confirmStepsFromRequest(req.ParentSteps)), normalizedParentTypes) ||
		!sameStrategyTypes(distinctStrategyTypes(confirmStepsFromRequest(req.ChildSteps)), normalizedChildTypes)

	targetPlanID := basePlan.ID
	targetPlanVersion := basePlan.PlanVersion
	targetSteps := baseSteps
	if !changed {
		// 用户没改策略，直接确认当前这份方案。
		if err := s.Records.ConfirmExistingPlan(ctx, ConfirmPlanWrite{
			DocumentID:    doc.ID,
			PlanID:        basePlan.ID,
			AdjustNote:    req.AdjustNote,
			ConfirmUserID: req.OperatorID,
		}); err != nil {
			return StrategyConfirmResult{}, err
		}
	} else {
		// 用户改了策略，旧方案作废，再写入一份新方案。
		newPlanID, err := s.IDs.Next()
		if err != nil {
			return StrategyConfirmResult{}, err
		}
		if err := s.Records.SaveAdjustedPlan(ctx, AdjustedPlanWrite{
			OldPlanID:        basePlan.ID,
			NewPlanID:        newPlanID,
			DocumentID:       doc.ID,
			AdjustNote:       req.AdjustNote,
			ConfirmUserID:    req.OperatorID,
			RecommendReason:  basePlan.RecommendReason,
			StrategySnapshot: "PARENT:" + pipelineSnapshot(normalizedParentTypes) + ";CHILD:" + pipelineSnapshot(normalizedChildTypes),
			Steps:            normalizedSteps,
		}); err != nil {
			return StrategyConfirmResult{}, err
		}
		// 新方案的版本号是入库时算出来的，所以保存后再读一次。
		savedPlan, err := s.Records.FindStrategyPlan(ctx, newPlanID)
		if err != nil {
			return StrategyConfirmResult{}, err
		}
		savedSteps, err := s.Records.ListStrategySteps(ctx, newPlanID)
		if err != nil {
			return StrategyConfirmResult{}, err
		}
		targetPlanID = savedPlan.ID
		targetPlanVersion = savedPlan.PlanVersion
		targetSteps = savedSteps
	}

	// 把解析任务推进到“策略确认”，并记下用户调整、用户确认日志。
	if err := s.appendConfirmLogs(ctx, doc.ID, req, changed, targetPlanID, normalizedParentTypes, normalizedChildTypes); err != nil {
		return StrategyConfirmResult{}, err
	}

	// 把最终方案转成前端需要的结构。ID 必须返回字符串。
	return StrategyConfirmResult{
		DocumentID:         formatID(doc.ID),
		PlanID:             formatID(targetPlanID),
		PlanVersion:        targetPlanVersion,
		StrategyStatus:     StrategyStatusConfirmed,
		StrategyStatusName: strategyStatusName(StrategyStatusConfirmed),
		Normalized:         normalized,
		ParentPipeline:     pipelineVO(pipelineParent, targetSteps),
		ChildPipeline:      pipelineVO(pipelineChild, targetSteps),
	}, nil
}

// appendConfirmLogs 在确认成功后更新解析任务阶段，并写入确认日志。
// 找不到解析任务时直接返回，不影响已经完成的方案确认。
func (s *Service) appendConfirmLogs(ctx context.Context, documentID int64, req StrategyConfirmRequest, changed bool, planID int64, parentTypes, childTypes []int) error {
	task, err := s.Records.FindLatestParseTask(ctx, documentID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	}
	// 阶段 4 表示策略确认。
	if err := s.Records.MarkTaskStage(ctx, task.ID, TaskStageStrategyConfirm); err != nil {
		return err
	}

	operatorType := OperatorTypeSystem
	if req.OperatorID > 0 {
		operatorType = OperatorTypeUser
	}
	// 只有用户改过策略时，才额外记一条“用户调整”日志。
	if changed {
		detail, err := json.Marshal(map[string]any{
			"parentStrategyTypes": parentTypes,
			"childStrategyTypes":  childTypes,
			"adjustNote":          req.AdjustNote,
		})
		if err != nil {
			return err
		}
		if err := s.Records.AppendTaskLog(ctx, TaskLog{
			TaskID:       task.ID,
			DocumentID:   documentID,
			StageType:    TaskStageStrategyConfirm,
			EventType:    LogEventUserAdjust,
			LogLevel:     LogLevelInfo,
			OperatorType: operatorType,
			OperatorID:   req.OperatorID,
			Content:      "用户调整了系统推荐策略。",
			DetailJSON:   string(detail),
		}); err != nil {
			return err
		}
	}

	// 无论有没有改策略，都要记一条“用户已确认”。
	detail, err := json.Marshal(map[string]any{
		"planId":              formatID(planID),
		"parentStrategyTypes": parentTypes,
		"childStrategyTypes":  childTypes,
	})
	if err != nil {
		return err
	}
	return s.Records.AppendTaskLog(ctx, TaskLog{
		TaskID:       task.ID,
		DocumentID:   documentID,
		StageType:    TaskStageStrategyConfirm,
		EventType:    LogEventUserConfirm,
		LogLevel:     LogLevelInfo,
		OperatorType: operatorType,
		OperatorID:   req.OperatorID,
		Content:      "用户已确认最终策略方案。",
		DetailJSON:   string(detail),
	})
}

// normalizeConfirmSteps 整理用户提交的父块、子块流水线。
// 它会去掉无效策略和重复策略，再补上步骤编号、角色、来源和推荐理由。
func normalizeConfirmSteps(parentSteps, childSteps []StrategyConfirmStep, baseSteps []StrategyStepRecord) []StrategyStep {
	// 先把原方案步骤按“流水线 + 策略类型”建索引，方便判断某一步是保留还是新增。
	baseByPipeline := map[string]map[int]StrategyStepRecord{
		pipelineParent: {},
		pipelineChild:  {},
	}
	for _, step := range baseSteps {
		pipeline := step.PipelineType
		if strings.TrimSpace(pipeline) == "" {
			pipeline = pipelineChild
		}
		pipeline = strings.ToUpper(pipeline)
		if _, ok := baseByPipeline[pipeline]; !ok {
			baseByPipeline[pipeline] = map[int]StrategyStepRecord{}
		}
		baseByPipeline[pipeline][step.StrategyType] = step
	}

	steps := make([]StrategyStep, 0, len(parentSteps)+len(childSteps))
	steps = append(steps, buildNormalizedSteps(pipelineParent, normalizePipelineTypes(parentSteps), baseByPipeline[pipelineParent])...)
	steps = append(steps, buildNormalizedSteps(pipelineChild, normalizePipelineTypes(childSteps), baseByPipeline[pipelineChild])...)
	return steps
}

// normalizePipelineTypes 把一条流水线里的步骤整理成策略类型列表。
// 先按 stepNo 排序，再丢掉未知类型和重复类型，只保留第一次出现的顺序。
func normalizePipelineTypes(steps []StrategyConfirmStep) []int {
	ordered := append([]StrategyConfirmStep(nil), steps...)
	sort.SliceStable(ordered, func(i, j int) bool {
		return confirmStepOrder(ordered[i].StepNo) < confirmStepOrder(ordered[j].StepNo)
	})

	types := make([]int, 0, len(ordered))
	seen := make(map[int]struct{}, len(ordered))
	for _, step := range ordered {
		if !knownStrategyType(step.StrategyType) {
			continue
		}
		if _, ok := seen[step.StrategyType]; ok {
			continue
		}
		seen[step.StrategyType] = struct{}{}
		types = append(types, step.StrategyType)
	}
	return types
}

// buildNormalizedSteps 把整理后的策略类型重新组装成可入库的步骤。
// 原方案里已有的类型记为“用户保留”，新加的类型记为“用户新增”。
func buildNormalizedSteps(pipeline string, types []int, baseSteps map[int]StrategyStepRecord) []StrategyStep {
	steps := make([]StrategyStep, 0, len(types))
	for index, strategyType := range types {
		step := StrategyStep{
			PipelineType:  pipeline,
			StepNo:        index + 1,
			StrategyType:  strategyType,
			StrategyRole:  strategyRole(index, strategyType),
			ExecuteStatus: strategyExecuteWaiting,
		}
		if base, ok := baseSteps[strategyType]; ok {
			step.SourceType = StrategySourceUserKeep
			step.RecommendReason = base.RecommendReason
		} else {
			step.SourceType = StrategySourceUserAdd
			step.RecommendReason = "用户手动追加该策略。"
		}
		steps = append(steps, step)
	}
	return steps
}

// pipelineStrategyTypes 取出某条流水线里的策略类型，并按 stepNo 排好顺序。
// 后面比较“用户有没有改策略”，比的就是这串类型列表。
func pipelineStrategyTypes(steps []StrategyStep, pipeline string) []int {
	ordered := append([]StrategyStep(nil), steps...)
	sort.SliceStable(ordered, func(i, j int) bool {
		return ordered[i].StepNo < ordered[j].StepNo
	})
	types := make([]int, 0)
	for _, step := range ordered {
		current := step.PipelineType
		if strings.TrimSpace(current) == "" {
			current = pipelineChild
		}
		if !strings.EqualFold(current, pipeline) {
			continue
		}
		types = append(types, step.StrategyType)
	}
	return types
}

// sameStrategyTypes 判断两组策略类型是否完全相同，包括顺序。
func sameStrategyTypes(left, right []int) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

// confirmStepsFromRequest 把请求里的步骤转成策略类型列表。
// 这里先保留用户原来的提交内容，后面再和整理结果比较，判断系统有没有改写过。
func confirmStepsFromRequest(steps []StrategyConfirmStep) []int {
	ordered := append([]StrategyConfirmStep(nil), steps...)
	sort.SliceStable(ordered, func(i, j int) bool {
		return confirmStepOrder(ordered[i].StepNo) < confirmStepOrder(ordered[j].StepNo)
	})
	types := make([]int, 0, len(ordered))
	for _, step := range ordered {
		if step.StrategyType == 0 {
			continue
		}
		types = append(types, step.StrategyType)
	}
	return types
}

// distinctStrategyTypes 去掉重复的策略类型，保留第一次出现的顺序。
func distinctStrategyTypes(types []int) []int {
	result := make([]int, 0, len(types))
	seen := make(map[int]struct{}, len(types))
	for _, strategyType := range types {
		if _, ok := seen[strategyType]; ok {
			continue
		}
		seen[strategyType] = struct{}{}
		result = append(result, strategyType)
	}
	return result
}

// recordsToSteps 把数据库读出的步骤行，转成后续比较和组装时使用的步骤结构。
func recordsToSteps(records []StrategyStepRecord) []StrategyStep {
	steps := make([]StrategyStep, 0, len(records))
	for _, record := range records {
		steps = append(steps, StrategyStep{
			PipelineType:    record.PipelineType,
			StepNo:          record.StepNo,
			StrategyType:    record.StrategyType,
			StrategyRole:    record.StrategyRole,
			SourceType:      record.SourceType,
			ExecuteStatus:   record.ExecuteStatus,
			RecommendReason: record.RecommendReason,
		})
	}
	return steps
}

// knownStrategyType 判断策略类型是否是当前支持的 1 结构切块、2 递归分块、3 语义分块、4 大模型智能切块。
func knownStrategyType(strategyType int) bool {
	return strategyType == strategyTypeStructure || strategyType == strategyTypeRecursive || strategyType == strategyTypeSemantic || strategyType == strategyTypeLLM
}

// confirmStepOrder 给步骤排序用。没有有效 stepNo 的步骤排到最后。
func confirmStepOrder(stepNo int) int {
	if stepNo <= 0 {
		return int(^uint(0) >> 1)
	}
	return stepNo
}
