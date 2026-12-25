package document

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"staragent/server/internal/indexing"
	"staragent/server/internal/platform/kafka"
)

const (
	TaskTypeIndexBuild     = 2
	IndexStatusBuilding    = 2
	IndexStatusSuccess     = 3
	IndexStatusFailed      = 4
	TaskStageChunkExecute  = 5
	TaskStageChunkPost     = 6
	TaskStageStoreComplete = 8
	PlanStatusExecuted     = 3
	StepExecuteRunning     = 2
	StepExecuteSuccess     = 3
	StepExecuteFailed      = 4
)

// ErrIndexTaskRunning 表示这篇文档已经有一条尚未结束的构建任务。
var ErrIndexTaskRunning = errors.New("当前文档已有索引任务正在执行")

// IndexDocument 是构建索引时需要的文档字段。
type IndexDocument struct {
	KnowledgeBaseID int64
	ID              int64
	ParseStatus     int
	StrategyStatus  int
	IndexStatus     int
	LastParseTaskID int64
	LastIndexTaskID int64
	CurrentPlanID   int64
}

// IndexTask 是构建任务查询需要的字段。
type IndexTask struct {
	ID                int64
	DocumentID        int64
	PlanID            int64
	SourceParseTaskID int64
	TaskType          int
	TaskStatus        int
	CurrentStage      int
	StartTime         time.Time
	FinishTime        time.Time
	CostMillis        int64
	ErrorCode         string
	ErrorMsg          string
}

// IndexBuildWrite 是提交构建时要写入的任务。
type IndexBuildWrite struct {
	TaskID            int64
	DocumentID        int64
	PlanID            int64
	SourceParseTaskID int64
	OperatorID        int64
	StrategySnapshot  string
}

// IndexBuildResult 是提交构建成功后返回给前端的数据。
type IndexBuildResult struct {
	DocumentID      string `json:"documentId"`
	TaskID          string `json:"taskId"`
	TaskType        int    `json:"taskType"`
	TaskTypeName    string `json:"taskTypeName"`
	TaskStatus      int    `json:"taskStatus"`
	TaskStatusName  string `json:"taskStatusName"`
	IndexStatus     int    `json:"indexStatus"`
	IndexStatusName string `json:"indexStatusName"`
}

// IndexBuildProgressResult 是构建进度弹窗读取的数据。
type IndexBuildProgressResult struct {
	DocumentID       string    `json:"documentId"`
	IndexStatus      int       `json:"indexStatus"`
	IndexStatusName  string    `json:"indexStatusName"`
	TaskID           string    `json:"taskId"`
	TaskType         int       `json:"taskType"`
	TaskTypeName     string    `json:"taskTypeName"`
	TaskStatus       int       `json:"taskStatus"`
	TaskStatusName   string    `json:"taskStatusName"`
	CurrentStage     int       `json:"currentStage"`
	CurrentStageName string    `json:"currentStageName"`
	StartTime        string    `json:"startTime"`
	FinishTime       string    `json:"finishTime"`
	CostMillis       int64     `json:"costMillis"`
	ElapsedMillis    int64     `json:"elapsedMillis"`
	ErrorCode        string    `json:"errorCode"`
	ErrorMsg         string    `json:"errorMsg"`
	Building         bool      `json:"building"`
	LatestLogID      string    `json:"latestLogId"`
	TotalLogCount    int64     `json:"totalLogCount"`
	Logs             []LogView `json:"logs"`
}

// ParentBlockRecord 是准备写入或读出的父块。
type ParentBlockRecord struct {
	SplitKey       string
	SeedPositions  []int
	Reused         bool
	ID             int64
	ParentNo       int
	SourceType     int
	SectionPath    string
	CanonicalPath  string
	Text           string
	CharCount      int
	TokenCount     int
	ChildCount     int
	StartChunkNo   int
	EndChunkNo     int
	PageRange      string
	SourceBlockIDs string
}

// ChunkRecord 是准备写入或读出的子块。
type ChunkRecord struct {
	AssetID            string
	ID                 int64
	ParentBlockID      int64
	ParentBlockNo      int
	ParentChildCount   int
	ParentStartChunkNo int
	ParentEndChunkNo   int
	ChunkNo            int
	SourceType         int
	SectionPath        string
	CanonicalPath      string
	Text               string
	ContentWithWeight  string
	ChunkType          string
	Title              string
	Keywords           string
	Questions          string
	CharCount          int
	TokenCount         int
	VectorStatus       int
	PageNo             *int
	PageRange          string
	BboxJSON           string
	SourceBlockIDs     string
}

// ChunkQueryResult 是切块列表。
type ChunkQueryResult struct {
	DocumentID  string        `json:"documentId"`
	TaskID      string        `json:"taskId"`
	PlanID      string        `json:"planId"`
	PageNo      int           `json:"pageNo"`
	PageSize    int           `json:"pageSize"`
	Total       int64         `json:"total"`
	ParentCount int64         `json:"parentCount"`
	Records     []ChunkItemVO `json:"records"`
}

// ChunkDetailResult 是单个子块详情。
type ChunkDetailResult struct {
	DocumentID    string         `json:"documentId"`
	TaskID        string         `json:"taskId"`
	PlanID        string         `json:"planId"`
	Chunk         ChunkItemVO    `json:"chunk"`
	ParentBlock   *ParentBlockVO `json:"parentBlock"`
	SiblingChunks []ChunkItemVO  `json:"siblingChunks"`
}

// ChunkItemVO 是返回给前端的一个子块。
type ChunkItemVO struct {
	ChunkID            string `json:"chunkId"`
	ParentBlockID      string `json:"parentBlockId"`
	ParentBlockNo      int    `json:"parentBlockNo"`
	ParentChildCount   int    `json:"parentChildCount"`
	ParentStartChunkNo int    `json:"parentStartChunkNo"`
	ParentEndChunkNo   int    `json:"parentEndChunkNo"`
	ChunkNo            int    `json:"chunkNo"`
	SectionPath        string `json:"sectionPath"`
	SourceType         int    `json:"sourceType"`
	SourceTypeName     string `json:"sourceTypeName"`
	CharCount          int    `json:"charCount"`
	TokenCount         int    `json:"tokenCount"`
	VectorStatus       int    `json:"vectorStatus"`
	VectorStatusName   string `json:"vectorStatusName"`
	PageNo             *int   `json:"pageNo"`
	PageRange          string `json:"pageRange"`
	BboxJSON           string `json:"bboxJson"`
	SourceBlockIDs     string `json:"sourceBlockIds"`
	ContentWithWeight  string `json:"contentWithWeight"`
	ChunkType          string `json:"chunkType"`
	Title              string `json:"title"`
	Keywords           string `json:"keywords"`
	Questions          string `json:"questions"`
	ChunkText          string `json:"chunkText"`
}

// ParentBlockVO 是返回给前端的一个父块。
type ParentBlockVO struct {
	ParentBlockID  string `json:"parentBlockId"`
	ParentBlockNo  int    `json:"parentBlockNo"`
	SectionPath    string `json:"sectionPath"`
	SourceType     int    `json:"sourceType"`
	SourceTypeName string `json:"sourceTypeName"`
	CharCount      int    `json:"charCount"`
	TokenCount     int    `json:"tokenCount"`
	ChildCount     int    `json:"childCount"`
	StartChunkNo   int    `json:"startChunkNo"`
	EndChunkNo     int    `json:"endChunkNo"`
	PageRange      string `json:"pageRange"`
	SourceBlockIDs string `json:"sourceBlockIds"`
	ParentText     string `json:"parentText"`
}

// BuildIndex 校验当前方案，创建构建任务，并在提交后投递 Kafka。
func (s *Service) BuildIndex(ctx context.Context, documentID, planID, operatorID int64) (IndexBuildResult, error) {
	if documentID <= 0 {
		return IndexBuildResult{}, &QueryError{Code: 20001, Message: "文档不存在"}
	}
	if planID <= 0 {
		return IndexBuildResult{}, &QueryError{Code: 20005, Message: "策略方案不存在"}
	}
	doc, err := s.Records.FindIndexDocument(ctx, documentID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return IndexBuildResult{}, &QueryError{Code: 20001, Message: "文档不存在"}
		}
		return IndexBuildResult{}, err
	}
	if doc.ParseStatus != ParseStatusSuccess || doc.StrategyStatus != StrategyStatusConfirmed {
		return IndexBuildResult{}, &QueryError{Code: 20004, Message: "当前文档尚未完成“解析成功 + 策略确认”，不能构建索引。"}
	}
	if doc.CurrentPlanID != planID {
		return IndexBuildResult{}, &QueryError{Code: 20005, Message: "当前文档的生效方案与请求方案不一致。"}
	}
	running, err := s.Records.CountRunningIndexTasks(ctx, documentID)
	if err != nil {
		return IndexBuildResult{}, err
	}
	if running > 0 {
		return IndexBuildResult{}, &QueryError{Code: 20007, Message: "当前文档已有索引任务正在执行"}
	}
	plan, err := s.Records.FindStrategyPlan(ctx, planID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return IndexBuildResult{}, &QueryError{Code: 20005, Message: "策略方案不存在"}
		}
		return IndexBuildResult{}, err
	}
	if plan.Status != 1 || plan.DocumentID != documentID {
		return IndexBuildResult{}, &QueryError{Code: 20005, Message: "策略方案不存在"}
	}
	if doc.LastParseTaskID <= 0 {
		return IndexBuildResult{}, &QueryError{Code: 20004, Message: "当前文档缺少可冻结的成功解析任务，不能构建索引。"}
	}
	parseTask, err := s.Records.FindTask(ctx, doc.LastParseTaskID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return IndexBuildResult{}, &QueryError{Code: 20004, Message: "当前文档缺少可冻结的成功解析任务，不能构建索引。"}
		}
		return IndexBuildResult{}, err
	}
	if parseTask.DocumentID != documentID || parseTask.TaskType != TaskTypeParseRoute || parseTask.TaskStatus != TaskStatusSuccess {
		return IndexBuildResult{}, &QueryError{Code: 20004, Message: "当前文档缺少可冻结的成功解析任务，不能构建索引。"}
	}

	taskID, err := s.IDs.Next()
	if err != nil {
		return IndexBuildResult{}, err
	}
	if err := s.Records.CreateIndexBuild(ctx, IndexBuildWrite{
		TaskID:            taskID,
		DocumentID:        documentID,
		PlanID:            planID,
		SourceParseTaskID: doc.LastParseTaskID,
		OperatorID:        operatorID,
		StrategySnapshot:  plan.StrategySnapshot,
	}); err != nil {
		if errors.Is(err, ErrIndexTaskRunning) {
			return IndexBuildResult{}, &QueryError{Code: 20007, Message: "当前文档已有索引任务正在执行"}
		}
		if errors.Is(err, sql.ErrNoRows) {
			return IndexBuildResult{}, &QueryError{Code: 20001, Message: "文档不存在"}
		}
		return IndexBuildResult{}, err
	}
	if s.IndexQueue == nil {
		_ = s.Records.MarkIndexSubmitFailed(context.WithoutCancel(ctx), documentID, taskID, "索引构建队列未配置")
		return IndexBuildResult{}, &QueryError{Code: 20008, Message: "异步任务投递失败"}
	}
	if err := s.IndexQueue.SendIndexBuild(ctx, kafka.IndexBuildMessage{
		DocumentID: documentID,
		TaskID:     taskID,
		PlanID:     planID,
	}); err != nil {
		message := clipMessage(err.Error())
		_ = s.Records.MarkIndexSubmitFailed(context.WithoutCancel(ctx), documentID, taskID, message)
		_ = s.Records.AppendTaskLog(ctx, TaskLog{
			TaskID:       taskID,
			DocumentID:   documentID,
			StageType:    TaskStageChunkExecute,
			EventType:    LogEventFailed,
			LogLevel:     LogLevelError,
			OperatorType: OperatorTypeSystem,
			Content:      "索引构建后台任务提交失败，未进入切块执行。",
			DetailJSON:   fmt.Sprintf(`{"error":%q}`, err.Error()),
		})
		return IndexBuildResult{}, &QueryError{Code: 20008, Message: "异步任务投递失败"}
	}
	return IndexBuildResult{
		DocumentID:      formatID(documentID),
		TaskID:          formatID(taskID),
		TaskType:        TaskTypeIndexBuild,
		TaskTypeName:    taskTypeName(TaskTypeIndexBuild),
		TaskStatus:      TaskStatusNew,
		TaskStatusName:  taskStatusName(TaskStatusNew),
		IndexStatus:     IndexStatusBuilding,
		IndexStatusName: indexStatusName(IndexStatusBuilding),
	}, nil
}

// QueryIndexBuildProgress 读取构建任务进度和增量日志。
func (s *Service) QueryIndexBuildProgress(ctx context.Context, documentID, taskID, sinceLogID int64, logLimit int) (IndexBuildProgressResult, error) {
	if documentID <= 0 {
		return IndexBuildProgressResult{}, &QueryError{Code: 20001, Message: "文档不存在"}
	}
	doc, err := s.Records.FindIndexDocument(ctx, documentID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return IndexBuildProgressResult{}, &QueryError{Code: 20001, Message: "文档不存在"}
		}
		return IndexBuildProgressResult{}, err
	}

	var task IndexTask
	if taskID > 0 {
		task, err = s.Records.FindIndexTask(ctx, taskID)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return IndexBuildProgressResult{}, &QueryError{Code: 20001, Message: "索引构建任务不存在。"}
			}
			return IndexBuildProgressResult{}, err
		}
		if task.DocumentID != doc.ID || task.TaskType != TaskTypeIndexBuild {
			return IndexBuildProgressResult{}, &QueryError{Code: 20001, Message: "索引构建任务不存在。"}
		}
	} else {
		task, err = s.Records.FindLatestIndexTask(ctx, documentID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return IndexBuildProgressResult{}, err
		}
	}

	limit := normalizeLogLimit(logLimit)
	logs := []TaskLogRecord{}
	var total int64
	if task.ID > 0 {
		total, err = s.Records.CountTaskLogs(ctx, task.ID)
		if err != nil {
			return IndexBuildProgressResult{}, err
		}
		logs, err = s.Records.ListTaskLogs(ctx, task.ID, sinceLogID, limit)
		if err != nil {
			return IndexBuildProgressResult{}, err
		}
	}
	_, stageName := stageView(task.CurrentStage)
	result := IndexBuildProgressResult{
		DocumentID:       formatID(doc.ID),
		IndexStatus:      doc.IndexStatus,
		IndexStatusName:  indexStatusName(doc.IndexStatus),
		TaskType:         task.TaskType,
		TaskTypeName:     taskTypeName(task.TaskType),
		TaskStatus:       task.TaskStatus,
		TaskStatusName:   taskStatusName(task.TaskStatus),
		CurrentStage:     task.CurrentStage,
		CurrentStageName: stageName,
		StartTime:        formatTime(task.StartTime),
		FinishTime:       formatTime(task.FinishTime),
		CostMillis:       task.CostMillis,
		ElapsedMillis:    elapsedMillis(task),
		ErrorCode:        task.ErrorCode,
		ErrorMsg:         task.ErrorMsg,
		Building:         task.ID > 0 && (task.TaskStatus == TaskStatusNew || task.TaskStatus == TaskStatusRunning || doc.IndexStatus == IndexStatusBuilding),
		TotalLogCount:    total,
		Logs:             toLogViews(logs),
	}
	if task.ID > 0 {
		result.TaskID = formatID(task.ID)
	}
	if len(logs) > 0 {
		result.LatestLogID = formatID(logs[len(logs)-1].ID)
	}
	return result, nil
}

// HandleIndexBuild 按已确认方案切块，并把父块、子块写入数据库。
func (s *Service) HandleIndexBuild(ctx context.Context, message kafka.IndexBuildMessage) error {
	unlock, err := s.Records.LockDocument(ctx, message.DocumentID)
	if err != nil {
		return err
	}
	defer unlock()
	doc, err := s.Records.FindIndexDocument(ctx, message.DocumentID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	}
	task, err := s.Records.FindIndexTask(ctx, message.TaskID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	}
	if task.DocumentID != doc.ID || task.TaskType != TaskTypeIndexBuild {
		return nil
	}
	if task.TaskStatus == TaskStatusSuccess || task.TaskStatus == TaskStatusFailed {
		return nil
	}
	planID := task.PlanID
	start := time.Now()
	stage := TaskStageChunkExecute
	if err := s.Records.MarkIndexBuilding(ctx, doc.ID, task.ID, start); err != nil {
		return err
	}
	if err := s.Records.UpdateStepExecuteStatus(ctx, planID, StepExecuteRunning); err != nil {
		return s.markIndexFailed(ctx, doc.ID, task.ID, planID, stage, start, err)
	}
	if err := s.Records.AppendTaskLog(ctx, TaskLog{
		TaskID:       task.ID,
		DocumentID:   doc.ID,
		StageType:    TaskStageChunkExecute,
		EventType:    LogEventStart,
		LogLevel:     LogLevelInfo,
		OperatorType: OperatorTypeSystem,
		Content:      "开始执行切块流水线。",
	}); err != nil {
		return s.markIndexFailed(ctx, doc.ID, task.ID, planID, stage, start, err)
	}

	sourceParseTaskID := task.SourceParseTaskID
	if sourceParseTaskID <= 0 {
		sourceParseTaskID = doc.LastParseTaskID
	}
	blocks, err := s.Records.ListParseBlocks(ctx, doc.ID, sourceParseTaskID)
	if err != nil {
		return s.markIndexFailed(ctx, doc.ID, task.ID, planID, stage, start, err)
	}
	steps, err := s.Records.ListStrategySteps(ctx, planID)
	if err != nil {
		return s.markIndexFailed(ctx, doc.ID, task.ID, planID, stage, start, err)
	}
	parents, children := splitPipelineSteps(steps)
	previous, err := s.Records.ParentSplits(ctx, doc.ID, doc.LastIndexTaskID)
	if err != nil {
		return s.markIndexFailed(ctx, doc.ID, task.ID, planID, stage, start, err)
	}
	built, err := indexing.BuildIncremental(ctx, toIndexBlocks(blocks), parents, children, indexing.DefaultOptions(), s.Splitter, previous)
	if err != nil {
		return s.markIndexFailed(ctx, doc.ID, task.ID, planID, stage, start, err)
	}
	reused := 0
	for _, parent := range built {
		if parent.Reused {
			reused++
		}
	}
	if err := s.Records.AppendTaskLog(ctx, TaskLog{
		TaskID:       task.ID,
		DocumentID:   doc.ID,
		StageType:    TaskStageChunkExecute,
		EventType:    LogEventComplete,
		LogLevel:     LogLevelInfo,
		OperatorType: OperatorTypeSystem,
		Content:      fmt.Sprintf("切块执行完成，%d 个父块中复用 %d 个的切分结果，子块共 %d 个。", len(built), reused, countChildren(built)),
		DetailJSON:   fmt.Sprintf(`{"parentCount":%d,"parentsReused":%d,"childCount":%d,"blockCount":%d}`, len(built), reused, countChildren(built), len(blocks)),
	}); err != nil {
		return s.markIndexFailed(ctx, doc.ID, task.ID, planID, stage, start, err)
	}

	stage = TaskStageChunkPost
	if err := s.Records.MarkTaskStage(ctx, task.ID, stage); err != nil {
		return s.markIndexFailed(ctx, doc.ID, task.ID, planID, stage, start, err)
	}
	parentRows, chunkRows, err := s.buildIndexRecords(built)
	if err != nil {
		return s.markIndexFailed(ctx, doc.ID, task.ID, planID, stage, start, err)
	}
	if len(parentRows) == 0 || len(chunkRows) == 0 {
		return s.markIndexFailed(ctx, doc.ID, task.ID, planID, stage, start, errors.New("当前方案没有生成可用的父块或子块。"))
	}
	if err := s.Records.AppendTaskLog(ctx, TaskLog{
		TaskID:       task.ID,
		DocumentID:   doc.ID,
		StageType:    TaskStageChunkPost,
		EventType:    LogEventComplete,
		LogLevel:     LogLevelInfo,
		OperatorType: OperatorTypeSystem,
		Content:      "切块后处理完成。",
		DetailJSON:   fmt.Sprintf(`{"parentCount":%d,"childCount":%d}`, len(parentRows), len(chunkRows)),
	}); err != nil {
		return s.markIndexFailed(ctx, doc.ID, task.ID, planID, stage, start, err)
	}
	p := Publication{Doc: doc, TaskID: task.ID, PlanID: planID, Start: start, Parents: parentRows, Chunks: chunkRows}
	old, cached, err := s.Records.Inventory(ctx, doc.ID, doc.LastIndexTaskID)
	if err == nil {
		err = s.Engine.prepare(ctx, &p, old, cached)
	}
	if err != nil {
		return s.markIndexFailed(ctx, doc.ID, task.ID, planID, stage, start, err)
	}
	stage = TaskStageStoreComplete
	if err = s.Records.Publish(ctx, p); err != nil {
		return s.markIndexFailed(ctx, doc.ID, task.ID, planID, stage, start, err)
	}
	if err := s.Records.AppendTaskLog(ctx, TaskLog{
		TaskID:       task.ID,
		DocumentID:   doc.ID,
		StageType:    TaskStageStoreComplete,
		EventType:    LogEventComplete,
		LogLevel:     LogLevelInfo,
		OperatorType: OperatorTypeSystem,
		Content:      fmt.Sprintf("索引已发布。新增 %d，移除 %d，复用 %d，新算向量 %d。", p.Stats.Added, p.Stats.Removed, p.Stats.Reused, p.Stats.Embedded),
		DetailJSON:   fmt.Sprintf(`{"taskId":"%d","parentCount":%d,"chunkCount":%d}`, task.ID, len(parentRows), len(chunkRows)),
	}); err != nil {
		return err
	}
	return nil
}

// QueryDocumentChunks 分页读取构建后的子块。
func (s *Service) QueryDocumentChunks(ctx context.Context, documentID, taskID int64, pageNo, pageSize int) (ChunkQueryResult, error) {
	if documentID <= 0 {
		return ChunkQueryResult{}, &QueryError{Code: 20001, Message: "文档不存在"}
	}
	doc, err := s.Records.FindIndexDocument(ctx, documentID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ChunkQueryResult{}, &QueryError{Code: 20001, Message: "文档不存在"}
		}
		return ChunkQueryResult{}, err
	}
	if pageNo <= 0 {
		pageNo = 1
	}
	if pageSize <= 0 {
		pageSize = 20
	}
	if pageSize > 100 {
		pageSize = 100
	}
	effectiveTaskID, planID, err := s.resolveChunkTask(ctx, doc, taskID)
	if err != nil {
		return ChunkQueryResult{}, err
	}
	if effectiveTaskID <= 0 {
		return ChunkQueryResult{
			DocumentID: formatID(doc.ID),
			PlanID:     formatID(doc.CurrentPlanID),
			PageNo:     pageNo,
			PageSize:   pageSize,
			Records:    []ChunkItemVO{},
		}, nil
	}
	total, err := s.Records.CountIndexChunks(ctx, doc.ID, effectiveTaskID)
	if err != nil {
		return ChunkQueryResult{}, err
	}
	parentCount, err := s.Records.CountIndexParents(ctx, doc.ID, effectiveTaskID)
	if err != nil {
		return ChunkQueryResult{}, err
	}
	rows, err := s.Records.ListIndexChunks(ctx, doc.ID, effectiveTaskID, (pageNo-1)*pageSize, pageSize)
	if err != nil {
		return ChunkQueryResult{}, err
	}
	records := make([]ChunkItemVO, 0, len(rows))
	for _, row := range rows {
		records = append(records, toChunkItemVO(row))
	}
	return ChunkQueryResult{
		DocumentID:  formatID(doc.ID),
		TaskID:      formatID(effectiveTaskID),
		PlanID:      formatID(planID),
		PageNo:      pageNo,
		PageSize:    pageSize,
		Total:       total,
		ParentCount: parentCount,
		Records:     records,
	}, nil
}

// QueryDocumentChunkDetail 读取一个子块、所属父块和同父子块。
func (s *Service) QueryDocumentChunkDetail(ctx context.Context, documentID, taskID, chunkID int64) (ChunkDetailResult, error) {
	if documentID <= 0 {
		return ChunkDetailResult{}, &QueryError{Code: 20001, Message: "文档不存在"}
	}
	if chunkID <= 0 {
		return ChunkDetailResult{}, &QueryError{Code: 20001, Message: "chunk 详情不存在。"}
	}
	doc, err := s.Records.FindIndexDocument(ctx, documentID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ChunkDetailResult{}, &QueryError{Code: 20001, Message: "文档不存在"}
		}
		return ChunkDetailResult{}, err
	}
	effectiveTaskID, planID, err := s.resolveChunkTask(ctx, doc, taskID)
	if err != nil {
		return ChunkDetailResult{}, err
	}
	if effectiveTaskID <= 0 {
		return ChunkDetailResult{}, &QueryError{Code: 20001, Message: "当前文档还没有可查看的 chunk 详情。"}
	}
	chunk, err := s.Records.FindIndexChunk(ctx, doc.ID, effectiveTaskID, chunkID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ChunkDetailResult{}, &QueryError{Code: 20001, Message: "chunk 详情不存在。"}
		}
		return ChunkDetailResult{}, err
	}
	result := ChunkDetailResult{
		DocumentID:    formatID(doc.ID),
		TaskID:        formatID(effectiveTaskID),
		PlanID:        formatID(planID),
		Chunk:         toChunkItemVO(chunk),
		SiblingChunks: []ChunkItemVO{toChunkItemVO(chunk)},
	}
	if chunk.ParentBlockID > 0 {
		parent, err := s.Records.FindParentBlock(ctx, doc.ID, effectiveTaskID, chunk.ParentBlockID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return ChunkDetailResult{}, err
		}
		if err == nil {
			vo := toParentBlockVO(parent)
			result.ParentBlock = &vo
		}
		siblings, err := s.Records.ListSiblingChunks(ctx, doc.ID, effectiveTaskID, chunk.ParentBlockID)
		if err != nil {
			return ChunkDetailResult{}, err
		}
		result.SiblingChunks = make([]ChunkItemVO, 0, len(siblings))
		for _, item := range siblings {
			result.SiblingChunks = append(result.SiblingChunks, toChunkItemVO(item))
		}
	}
	return result, nil
}

func (s *Service) resolveChunkTask(ctx context.Context, doc IndexDocument, taskID int64) (int64, int64, error) {
	if taskID > 0 {
		task, err := s.Records.FindIndexTask(ctx, taskID)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return 0, 0, &QueryError{Code: 20001, Message: "切块任务不存在。"}
			}
			return 0, 0, err
		}
		if task.DocumentID != doc.ID || task.TaskType != TaskTypeIndexBuild || task.TaskStatus != TaskStatusSuccess {
			return 0, 0, &QueryError{Code: 20001, Message: "切块任务不存在。"}
		}
		return task.ID, task.PlanID, nil
	}
	if doc.LastIndexTaskID > 0 {
		task, err := s.Records.FindIndexTask(ctx, doc.LastIndexTaskID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return 0, 0, err
		}
		if err == nil {
			return task.ID, task.PlanID, nil
		}
	}
	return 0, doc.CurrentPlanID, nil
}

func (s *Service) markIndexFailed(ctx context.Context, documentID, taskID, planID int64, stage int, start time.Time, cause error) error {
	message := clipMessage(cause.Error())
	if err := s.Records.MarkIndexFailed(ctx, documentID, taskID, stage, start, message); err != nil {
		return err
	}
	if planID > 0 {
		if err := s.Records.UpdateStepExecuteStatus(ctx, planID, StepExecuteFailed); err != nil {
			return err
		}
	}
	detail, err := json.Marshal(map[string]string{"error": cause.Error()})
	if err != nil {
		return err
	}
	if err := s.Records.AppendTaskLog(ctx, TaskLog{
		TaskID:       taskID,
		DocumentID:   documentID,
		StageType:    stage,
		EventType:    LogEventFailed,
		LogLevel:     LogLevelError,
		OperatorType: OperatorTypeSystem,
		Content:      "索引构建失败。",
		DetailJSON:   string(detail),
	}); err != nil {
		return err
	}
	return nil
}

func (s *Service) buildIndexRecords(parents []indexing.ParentChunk) ([]ParentBlockRecord, []ChunkRecord, error) {
	parentRows := make([]ParentBlockRecord, 0, len(parents))
	chunkRows := make([]ChunkRecord, 0)
	chunkNo := 1
	for i, parent := range parents {
		text := strings.TrimSpace(parent.Text)
		if text == "" {
			continue
		}
		parentID, err := s.IDs.Next()
		if err != nil {
			return nil, nil, err
		}
		startChunkNo := chunkNo
		childCount := 0
		positions := make([]int, 0, len(parent.Children))
		for _, child := range parent.Children {
			childText := strings.TrimSpace(child.Text)
			if childText == "" {
				continue
			}
			chunkID, err := s.IDs.Next()
			if err != nil {
				return nil, nil, err
			}
			chunkRows = append(chunkRows, ChunkRecord{
				ID:             chunkID,
				ParentBlockID:  parentID,
				ChunkNo:        chunkNo,
				SectionPath:    firstNonEmpty(child.SectionPath, parent.SectionPath),
				CanonicalPath:  firstNonEmpty(child.CanonicalPath, parent.CanonicalPath),
				Text:           childText,
				CharCount:      utf8.RuneCountInString(childText),
				TokenCount:     utf8.RuneCountInString(childText),
				PageRange:      firstNonEmpty(child.PageRange, parent.PageRange),
				SourceBlockIDs: encodeIDs(child.SourceBlockIDs),
			})
			chunkNo++
			childCount++
			positions = append(positions, child.Seed)
		}
		if childCount == 0 {
			continue
		}
		parentRows = append(parentRows, ParentBlockRecord{
			SplitKey: parent.SplitKey, Reused: parent.Reused, SeedPositions: positions,
			ID:             parentID,
			ParentNo:       i + 1,
			SectionPath:    parent.SectionPath,
			CanonicalPath:  parent.CanonicalPath,
			Text:           text,
			CharCount:      utf8.RuneCountInString(text),
			TokenCount:     utf8.RuneCountInString(text),
			ChildCount:     childCount,
			StartChunkNo:   startChunkNo,
			EndChunkNo:     chunkNo - 1,
			PageRange:      parent.PageRange,
			SourceBlockIDs: encodeIDs(parent.SourceBlockIDs),
		})
	}
	return parentRows, chunkRows, nil
}

func splitPipelineSteps(steps []StrategyStepRecord) ([]indexing.Step, []indexing.Step) {
	parents := make([]indexing.Step, 0)
	children := make([]indexing.Step, 0)
	for _, step := range steps {
		item := indexing.Step{StepNo: step.StepNo, StrategyType: step.StrategyType}
		if strings.EqualFold(step.PipelineType, pipelineParent) {
			parents = append(parents, item)
			continue
		}
		if strings.EqualFold(step.PipelineType, pipelineChild) {
			children = append(children, item)
		}
	}
	return parents, children
}

func toIndexBlocks(blocks []ParseBlock) []indexing.Block {
	result := make([]indexing.Block, 0, len(blocks))
	for _, block := range blocks {
		result = append(result, indexing.Block{
			ID:            block.ID,
			BlockNo:       block.BlockNo,
			BlockType:     block.BlockType,
			SectionPath:   block.SectionPath,
			CanonicalPath: block.CanonicalPath,
			PageNo:        block.PageNo,
			PageRange:     block.PageRange,
			Text:          block.Text,
			TableHTML:     block.TableHTML,
			ImageCaption:  block.ImageCaption,
		})
	}
	return result
}

func toChunkItemVO(chunk ChunkRecord) ChunkItemVO {
	return ChunkItemVO{
		ChunkID:            formatID(chunk.ID),
		ParentBlockID:      formatID(chunk.ParentBlockID),
		ParentBlockNo:      chunk.ParentBlockNo,
		ParentChildCount:   chunk.ParentChildCount,
		ParentStartChunkNo: chunk.ParentStartChunkNo,
		ParentEndChunkNo:   chunk.ParentEndChunkNo,
		ChunkNo:            chunk.ChunkNo,
		SectionPath:        chunk.SectionPath,
		SourceType:         chunk.SourceType,
		SourceTypeName:     "原文切块",
		CharCount:          chunk.CharCount,
		TokenCount:         chunk.TokenCount,
		VectorStatus:       chunk.VectorStatus,
		VectorStatusName:   vectorStatusName(chunk.VectorStatus),
		PageNo:             chunk.PageNo,
		PageRange:          chunk.PageRange,
		BboxJSON:           chunk.BboxJSON,
		SourceBlockIDs:     chunk.SourceBlockIDs,
		ContentWithWeight:  chunk.ContentWithWeight,
		ChunkType:          chunk.ChunkType,
		Title:              chunk.Title,
		Keywords:           chunk.Keywords,
		Questions:          chunk.Questions,
		ChunkText:          chunk.Text,
	}
}

func toParentBlockVO(parent ParentBlockRecord) ParentBlockVO {
	sourceType := parent.SourceType
	if sourceType == 0 {
		sourceType = 1
	}
	return ParentBlockVO{
		ParentBlockID:  formatID(parent.ID),
		ParentBlockNo:  parent.ParentNo,
		SectionPath:    parent.SectionPath,
		SourceType:     sourceType,
		SourceTypeName: "原文切块",
		CharCount:      parent.CharCount,
		TokenCount:     parent.TokenCount,
		ChildCount:     parent.ChildCount,
		StartChunkNo:   parent.StartChunkNo,
		EndChunkNo:     parent.EndChunkNo,
		PageRange:      parent.PageRange,
		SourceBlockIDs: parent.SourceBlockIDs,
		ParentText:     parent.Text,
	}
}

func vectorStatusName(code int) string {
	switch code {
	case 1:
		return "待向量化"
	case 2:
		return "向量化中"
	case 3:
		return "向量化成功"
	case 4:
		return "向量化失败"
	default:
		return ""
	}
}

func encodeIDs(ids []int64) string {
	if len(ids) == 0 {
		return ""
	}
	body, err := json.Marshal(ids)
	if err != nil {
		return ""
	}
	return string(body)
}

func countChildren(parents []indexing.ParentChunk) int {
	total := 0
	for _, parent := range parents {
		total += len(parent.Children)
	}
	return total
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func elapsedMillis(task IndexTask) int64 {
	if task.CostMillis > 0 {
		return task.CostMillis
	}
	if task.StartTime.IsZero() {
		return 0
	}
	end := time.Now()
	if !task.FinishTime.IsZero() {
		end = task.FinishTime
	}
	return end.Sub(task.StartTime).Milliseconds()
}
