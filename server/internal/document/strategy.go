package document

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"strings"

	"staragent/server/internal/ragtools"
)

const (
	strategyTypeStructure = 1
	strategyTypeRecursive = 2
	strategyTypeSemantic  = 3
	strategyTypeLLM       = 4

	strategyRolePrimary       = 1
	strategyRoleOptimize      = 2
	strategyRoleLengthControl = 3

	strategySourceRecommend = 1
	strategyExecuteWaiting  = 1

	planSourceRecommend = 1
	planStatusWaiting   = 1

	pipelineParent = "PARENT"
	pipelineChild  = "CHILD"

	childRecursiveMaxChars  = 800
	childSemanticMinChars   = 240
	parentRecursiveMaxChars = 2200
	stableHeadingCount      = 2
	fileTypeXLSX            = 7
)

// StrategyPlan 是一次系统推荐要写入的方案。
type StrategyPlan struct {
	ParseTaskID         int64
	ID                  int64
	DocumentID          int64
	StrategySnapshot    string
	RecommendReason     string
	StructureLevel      int
	ContentQualityLevel int
	Steps               []StrategyStep
}

// StrategyStep 是方案里的一步。
type StrategyStep struct {
	PipelineType    string
	StepNo          int
	StrategyType    int
	StrategyRole    int
	SourceType      int
	ExecuteStatus   int
	RecommendReason string
}

// StrategyDocument 是方案查询需要的文档字段。
type StrategyDocument struct {
	ID             int64
	Name           string
	ParseStatus    int
	StrategyStatus int
	IndexStatus    int
	ParseErrorMsg  string
	CurrentPlanID  int64
}

// StrategyPlanRecord 是方案表中的一行。
type StrategyPlanRecord struct {
	ID               int64
	DocumentID       int64
	PlanVersion      int
	PlanSource       int
	PlanStatus       int
	StrategySnapshot string
	RecommendReason  string
	Status           int
}

// StrategyStepRecord 是步骤表中的一行。
type StrategyStepRecord struct {
	ID              int64
	PlanID          int64
	PipelineType    string
	StepNo          int
	StrategyType    int
	StrategyRole    int
	SourceType      int
	ExecuteStatus   int
	RecommendReason string
}

// StrategyPlanQueryResult 是策略方案查询返回给前端的数据。
type StrategyPlanQueryResult struct {
	DocumentID         string          `json:"documentId"`
	DocumentName       string          `json:"documentName"`
	ParseStatus        int             `json:"parseStatus"`
	ParseStatusName    string          `json:"parseStatusName"`
	StrategyStatus     int             `json:"strategyStatus"`
	StrategyStatusName string          `json:"strategyStatusName"`
	IndexStatus        int             `json:"indexStatus"`
	IndexStatusName    string          `json:"indexStatusName"`
	ParseErrorMsg      string          `json:"parseErrorMsg"`
	PlanReady          bool            `json:"planReady"`
	Plan               *StrategyPlanVO `json:"plan"`
}

// StrategyPlanVO 是当前生效方案。
type StrategyPlanVO struct {
	PlanID           string             `json:"planId"`
	PlanVersion      int                `json:"planVersion"`
	PlanSource       int                `json:"planSource"`
	PlanSourceName   string             `json:"planSourceName"`
	PlanStatus       int                `json:"planStatus"`
	PlanStatusName   string             `json:"planStatusName"`
	StrategySnapshot string             `json:"strategySnapshot"`
	RecommendReason  string             `json:"recommendReason"`
	ParentPipeline   StrategyPipelineVO `json:"parentPipeline"`
	ChildPipeline    StrategyPipelineVO `json:"childPipeline"`
}

// StrategyPipelineVO 是父块或子块流水线。
type StrategyPipelineVO struct {
	PipelineType     string           `json:"pipelineType"`
	PipelineTypeName string           `json:"pipelineTypeName"`
	StrategySnapshot string           `json:"strategySnapshot"`
	Steps            []StrategyStepVO `json:"steps"`
}

// StrategyStepVO 是返回给前端的一步策略。
type StrategyStepVO struct {
	StepNo            int    `json:"stepNo"`
	PipelineType      string `json:"pipelineType"`
	PipelineTypeName  string `json:"pipelineTypeName"`
	StrategyType      int    `json:"strategyType"`
	StrategyName      string `json:"strategyName"`
	StrategyRole      int    `json:"strategyRole"`
	StrategyRoleName  string `json:"strategyRoleName"`
	SourceType        int    `json:"sourceType"`
	SourceTypeName    string `json:"sourceTypeName"`
	ExecuteStatus     int    `json:"executeStatus"`
	ExecuteStatusName string `json:"executeStatusName"`
	RecommendReason   string `json:"recommendReason"`
}

type strategyDraft struct {
	Snapshot string
	Reason   string
	Steps    []StrategyStep
}

// QueryStrategyPlan 读取文档当前的推荐方案。方案还没生成时返回 planReady=false。
func (s *Service) QueryStrategyPlan(ctx context.Context, documentID int64) (StrategyPlanQueryResult, error) {
	if documentID <= 0 {
		return StrategyPlanQueryResult{}, &QueryError{Code: 20001, Message: "文档不存在"}
	}
	doc, err := s.Records.FindStrategyDocument(ctx, documentID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return StrategyPlanQueryResult{}, &QueryError{Code: 20001, Message: "文档不存在"}
		}
		return StrategyPlanQueryResult{}, err
	}
	result := StrategyPlanQueryResult{
		DocumentID:         formatID(doc.ID),
		DocumentName:       doc.Name,
		ParseStatus:        doc.ParseStatus,
		ParseStatusName:    parseStatusName(doc.ParseStatus),
		StrategyStatus:     doc.StrategyStatus,
		StrategyStatusName: strategyStatusName(doc.StrategyStatus),
		IndexStatus:        doc.IndexStatus,
		IndexStatusName:    indexStatusName(doc.IndexStatus),
		ParseErrorMsg:      doc.ParseErrorMsg,
	}
	if doc.CurrentPlanID <= 0 {
		return result, nil
	}
	plan, err := s.Records.FindStrategyPlan(ctx, doc.CurrentPlanID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return result, nil
		}
		return StrategyPlanQueryResult{}, err
	}
	if plan.Status != 1 {
		return result, nil
	}
	steps, err := s.Records.ListStrategySteps(ctx, plan.ID)
	if err != nil {
		return StrategyPlanQueryResult{}, err
	}
	result.PlanReady = true
	result.Plan = &StrategyPlanVO{
		PlanID:           formatID(plan.ID),
		PlanVersion:      plan.PlanVersion,
		PlanSource:       plan.PlanSource,
		PlanSourceName:   planSourceName(plan.PlanSource),
		PlanStatus:       plan.PlanStatus,
		PlanStatusName:   planStatusName(plan.PlanStatus),
		StrategySnapshot: plan.StrategySnapshot,
		RecommendReason:  plan.RecommendReason,
		ParentPipeline:   pipelineVO(pipelineParent, steps),
		ChildPipeline:    pipelineVO(pipelineChild, steps),
	}
	return result, nil
}

func recommendStrategy(fileType int, result ragtools.ParseResult, llmAvailable bool) strategyDraft {
	goodQuality := qualityGood(result)
	parentTypes := make([]int, 0, 2)
	parentReasons := map[int]string{}
	reasons := make([]string, 0, 4)

	switch {
	case hasStableStructure(fileType, result):
		parentTypes = append(parentTypes, strategyTypeStructure)
		parentReasons[strategyTypeStructure] = "检测到文档具有较明显的标题或章节结构，父块优先保留天然章节边界。"
		reasons = append(reasons, "父块流水线优先采用基于文档结构切块，保留回答阶段需要的大语义单元。")
		if shouldUseParentRecursive(result) {
			parentTypes = append(parentTypes, strategyTypeRecursive)
			parentReasons[strategyTypeRecursive] = "文档较长或存在超长段落，结构切块后继续用父块递归分块控制长度。"
			reasons = append(reasons, "父块流水线追加递归分块，用于控制回答单元长度。")
		}
	case !goodQuality && llmAvailable:
		parentTypes = append(parentTypes, strategyTypeLLM, strategyTypeRecursive)
		parentReasons[strategyTypeLLM] = "文档缺少稳定结构且内容质量偏低，父块先使用大模型智能切块寻找大语义边界。"
		parentReasons[strategyTypeRecursive] = "大模型切块后继续用父块递归分块，保证回答单元不超过长度上限。"
		reasons = append(reasons, "父块流水线采用大模型智能切块，并追加递归分块控制长度。")
	default:
		parentTypes = append(parentTypes, strategyTypeRecursive)
		parentReasons[strategyTypeRecursive] = "未识别出稳定结构时，父块先使用较大粒度的递归分块作为稳定回答单元。"
		reasons = append(reasons, "父块流水线未命中明显结构信号，默认使用较大粒度递归分块作为回答单元。")
	}

	childTypes := make([]int, 0, 2)
	childReasons := map[int]string{}
	if !goodQuality && llmAvailable {
		childTypes = append(childTypes, strategyTypeLLM)
		childReasons[strategyTypeLLM] = "正文质量不好，子块先使用大模型智能切块处理乱码或段落粘连文本。"
		reasons = append(reasons, "子块流水线采用大模型智能切块，处理质量不好的正文。")
	} else if shouldUseSemantic(result) {
		childTypes = append(childTypes, strategyTypeSemantic)
		childReasons[strategyTypeSemantic] = "文本主题边界相对明确，子块先使用语义分块优化召回边界。"
		reasons = append(reasons, "子块流水线优先采用语义分块，优化召回边界和主题完整性。")
	}
	if shouldUseRecursive(result) || containsStrategyType(childTypes, strategyTypeLLM) || len(childTypes) == 0 {
		childTypes = append(childTypes, strategyTypeRecursive)
		childReasons[strategyTypeRecursive] = "文档整体较长、存在超长段落，或需要在增强切块后追加长度控制步骤。"
		reasons = append(reasons, "子块流水线追加递归分块，用于控制召回单元长度。")
	}

	parentSteps := draftSteps(pipelineParent, parentTypes, parentReasons)
	childSteps := draftSteps(pipelineChild, childTypes, childReasons)
	return strategyDraft{
		Snapshot: "PARENT:" + pipelineSnapshot(parentTypes) + ";CHILD:" + pipelineSnapshot(childTypes),
		Reason:   strings.Join(reasons, "；"),
		Steps:    append(parentSteps, childSteps...),
	}
}

func hasStableStructure(fileType int, result ragtools.ParseResult) bool {
	if fileType == fileTypeXLSX {
		return true
	}
	return result.HeadingCount >= stableHeadingCount
}

func shouldUseParentRecursive(result ragtools.ParseResult) bool {
	return result.CharCount >= parentRecursiveMaxChars || result.MaxParagraphLength >= parentRecursiveMaxChars
}

func shouldUseRecursive(result ragtools.ParseResult) bool {
	return result.CharCount >= childRecursiveMaxChars || result.MaxParagraphLength >= childRecursiveMaxChars
}

func shouldUseSemantic(result ragtools.ParseResult) bool {
	return qualityGood(result) && result.CharCount >= childSemanticMinChars && result.ParagraphCount >= 3
}

func qualityGood(result ragtools.ParseResult) bool {
	text := strings.TrimSpace(result.ParsedText)
	if text == "" {
		return false
	}
	if replacementRatio(text) > 0.02 {
		return false
	}
	if result.CharCount >= childRecursiveMaxChars && result.ParagraphCount <= 1 {
		return false
	}
	return true
}

func replacementRatio(text string) float64 {
	if text == "" {
		return 0
	}
	total := 0
	broken := 0
	for _, current := range text {
		total++
		if current == '\uFFFD' {
			broken++
		}
	}
	if total == 0 {
		return 0
	}
	return float64(broken) / float64(total)
}

func containsStrategyType(types []int, strategyType int) bool {
	for _, current := range types {
		if current == strategyType {
			return true
		}
	}
	return false
}

func draftSteps(pipeline string, types []int, reasons map[int]string) []StrategyStep {
	steps := make([]StrategyStep, 0, len(types))
	for index, strategyType := range types {
		reason := reasons[strategyType]
		if reason == "" {
			reason = "系统为当前流水线生成的推荐步骤。"
		}
		steps = append(steps, StrategyStep{
			PipelineType:    pipeline,
			StepNo:          index + 1,
			StrategyType:    strategyType,
			StrategyRole:    strategyRole(index, strategyType),
			SourceType:      strategySourceRecommend,
			ExecuteStatus:   strategyExecuteWaiting,
			RecommendReason: reason,
		})
	}
	return steps
}

func strategyRole(index, strategyType int) int {
	if index == 0 {
		return strategyRolePrimary
	}
	if strategyType == strategyTypeRecursive {
		return strategyRoleLengthControl
	}
	return strategyRoleOptimize
}

func pipelineSnapshot(types []int) string {
	parts := make([]string, 0, len(types))
	for _, strategyType := range types {
		parts = append(parts, strconv.Itoa(strategyType))
	}
	return strings.Join(parts, ",")
}

func pipelineVO(pipeline string, steps []StrategyStepRecord) StrategyPipelineVO {
	view := StrategyPipelineVO{
		PipelineType:     pipeline,
		PipelineTypeName: pipelineTypeName(pipeline),
		Steps:            []StrategyStepVO{},
	}
	types := make([]int, 0)
	for _, step := range steps {
		current := step.PipelineType
		if current == "" {
			current = pipelineChild
		}
		if !strings.EqualFold(current, pipeline) {
			continue
		}
		types = append(types, step.StrategyType)
		view.Steps = append(view.Steps, StrategyStepVO{
			StepNo:            step.StepNo,
			PipelineType:      pipeline,
			PipelineTypeName:  pipelineTypeName(pipeline),
			StrategyType:      step.StrategyType,
			StrategyName:      strategyTypeName(step.StrategyType),
			StrategyRole:      step.StrategyRole,
			StrategyRoleName:  strategyRoleName(step.StrategyRole),
			SourceType:        step.SourceType,
			SourceTypeName:    strategySourceName(step.SourceType),
			ExecuteStatus:     step.ExecuteStatus,
			ExecuteStatusName: strategyExecuteName(step.ExecuteStatus),
			RecommendReason:   step.RecommendReason,
		})
	}
	view.StrategySnapshot = pipelineSnapshot(types)
	return view
}

func pipelineTypeName(pipeline string) string {
	if strings.EqualFold(pipeline, pipelineParent) {
		return "父块流水线"
	}
	return "子块流水线"
}

func strategyTypeName(code int) string {
	switch code {
	case strategyTypeStructure:
		return "基于文档结构切块"
	case strategyTypeRecursive:
		return "递归分块"
	case strategyTypeSemantic:
		return "语义分块"
	case strategyTypeLLM:
		return "大模型智能切块"
	default:
		return ""
	}
}

func strategyRoleName(code int) string {
	switch code {
	case strategyRolePrimary:
		return "主策略"
	case strategyRoleOptimize:
		return "优化策略"
	case strategyRoleLengthControl:
		return "长度控制策略"
	case 4:
		return "增强策略"
	default:
		return ""
	}
}

func strategySourceName(code int) string {
	switch code {
	case 1:
		return "系统推荐"
	case 2:
		return "用户新增"
	case 3:
		return "用户保留"
	default:
		return ""
	}
}

func strategyExecuteName(code int) string {
	switch code {
	case 1:
		return "待执行"
	case 2:
		return "执行中"
	case 3:
		return "执行成功"
	case 4:
		return "执行失败"
	case 5:
		return "已跳过"
	default:
		return ""
	}
}

func planSourceName(code int) string {
	switch code {
	case 1:
		return "系统推荐"
	case 2:
		return "用户调整"
	default:
		return ""
	}
}

func planStatusName(code int) string {
	switch code {
	case 1:
		return "待确认"
	case 2:
		return "已确认"
	case 3:
		return "已执行"
	case 4:
		return "已废弃"
	default:
		return ""
	}
}
