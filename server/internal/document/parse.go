package document

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"staragent/server/internal/platform/kafka"
	"staragent/server/internal/ragtools"
)

// 任务状态，写入 nexus_agent_document_task.task_status。
const (
	TaskStatusRunning = 2 // 解析消费者开始处理后，任务进入进行中。
	TaskStatusSuccess = 3 // 解析和策略推荐都完成后，任务成功。
	TaskStatusFailed  = 4 // 任一步失败后，任务失败。
)

// 任务阶段，写入 nexus_agent_document_task.current_stage。
const (
	TaskStageContentParse = 2 // 当前阶段是内容解析。
	TaskStageStrategy     = 3 // 解析产物保存完成后，进入策略路由。
)

// 文档解析状态，写入 nexus_agent_document.parse_status。
const (
	ParseStatusSuccess = 3 // 文档解析成功。
	ParseStatusFailed  = 4 // 文档解析失败。
)

// 策略状态，写入 nexus_agent_document.strategy_status。
const (
	StrategyStatusRecommended = 2 // 系统已经生成推荐方案。
)

// 日志事件，写入 nexus_agent_document_task_log.event_type。
const (
	LogEventStart     = 1 // 阶段开始。
	LogEventComplete  = 2 // 阶段完成。
	LogEventFailed    = 3 // 阶段失败。
	LogEventRecommend = 4 // 系统生成推荐策略。
)

// 日志级别，写入 nexus_agent_document_task_log.log_level。
const (
	LogLevelInfo  = 1
	LogLevelError = 3
)

// 操作人类型，写入 nexus_agent_document_task_log.operator_type。
const (
	OperatorTypeSystem = 1 // 解析由系统消费者触发。
)

// ParseDocument 是解析时从文档表读出的字段。
type ParseDocument struct {
	ID               int64
	OriginalFileName string
	FileType         int
	MimeType         string
	BucketName       string
	ObjectName       string
	ParseStatus      int
	StrategyStatus   int
	IndexStatus      int
	LastParseTaskID  int64
	CurrentPlanID    int64
}

// ParseTask 是解析时从任务表读出的字段。
type ParseTask struct {
	ReusePlanID       int64
	ID                int64
	DocumentID        int64
	PlanID            int64
	SourceParseTaskID int64
	TaskType          int
	TaskStatus        int
	CurrentStage      int
}

// ParseBlock 是准备写入 nexus_agent_document_block 的一个解析块。
type ParseBlock struct {
	ID                int64
	BlockNo           int
	BlockType         string
	ParentBlockNo     *int
	SectionPath       string
	CanonicalPath     string
	PageNo            *int
	PageRange         string
	BboxJSON          string
	Text              string
	ContentWithWeight string
	TableHTML         string
	ImageCaption      string
	MetadataJSON      string
}

// TaskLog 是解析过程中追加的一条任务日志。日志 ID 由存储层生成。
type TaskLog struct {
	TaskID       int64
	DocumentID   int64
	StageType    int
	EventType    int
	LogLevel     int
	OperatorType int
	OperatorID   int64
	Content      string
	DetailJSON   string
}

// HandleParseRoute 处理一条解析消息。消息里只有文档 ID 和任务 ID。
func (s *Service) HandleParseRoute(ctx context.Context, message kafka.ParseRouteMessage) error {
	unlock, err := s.Records.LockDocument(ctx, message.DocumentID)
	if err != nil {
		return err
	}
	defer unlock()
	doc, err := s.Records.FindDocument(ctx, message.DocumentID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	}
	task, err := s.Records.FindTask(ctx, message.TaskID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	}
	if task.DocumentID != doc.ID || task.TaskType != TaskTypeParseRoute {
		return nil
	}
	// A redelivery may follow a crash between saving the plan and queueing the build.
	if task.TaskStatus == TaskStatusFailed {
		return nil
	}
	if doc.ParseStatus == ParseStatusSuccess && doc.LastParseTaskID == task.ID && doc.CurrentPlanID > 0 {
		if task.TaskStatus != TaskStatusSuccess {
			if err := s.Records.MarkTaskSucceeded(ctx, task.ID, TaskStageStrategy, time.Now()); err != nil {
				return err
			}
		}
		if task.ReusePlanID != 0 && doc.IndexStatus == IndexStatusWaiting {
			if doc.StrategyStatus == StrategyStatusConfirmed {
				_, err := s.BuildIndex(ctx, doc.ID, doc.CurrentPlanID, 0)
				return err
			}
			return s.completeAutoBuild(ctx, doc.ID, doc.CurrentPlanID, task)
		}
		return nil
	}
	if task.TaskStatus == TaskStatusSuccess {
		return nil
	}

	start := time.Now()
	stage := TaskStageContentParse
	if err := s.Records.MarkTaskParsing(ctx, task.ID, start); err != nil {
		return err
	}
	if err := s.Records.MarkDocumentParsing(ctx, doc.ID); err != nil {
		return s.markParseFailed(ctx, doc.ID, task.ID, stage, start, err)
	}
	if err := s.Records.AppendTaskLog(ctx, TaskLog{
		TaskID:       task.ID,
		DocumentID:   doc.ID,
		StageType:    TaskStageContentParse,
		EventType:    LogEventStart,
		LogLevel:     LogLevelInfo,
		OperatorType: OperatorTypeSystem,
		Content:      "开始解析文档内容。",
	}); err != nil {
		return s.markParseFailed(ctx, doc.ID, task.ID, stage, start, err)
	}

	body, err := s.Objects.DownloadOriginal(ctx, doc.ObjectName)
	if err != nil {
		return s.markParseFailed(ctx, doc.ID, task.ID, stage, start, err)
	}
	fileType, err := fileTypeName(doc.FileType)
	if err != nil {
		return s.markParseFailed(ctx, doc.ID, task.ID, stage, start, err)
	}
	result, err := s.Parser.Parse(ctx, ragtools.ParseRequest{
		FileName:      doc.OriginalFileName,
		MimeType:      doc.MimeType,
		FileType:      fileType,
		ContentBase64: base64.StdEncoding.EncodeToString(body),
	})
	if err != nil {
		return s.markParseFailed(ctx, doc.ID, task.ID, stage, start, err)
	}
	if strings.TrimSpace(result.ParsedText) == "" {
		return s.markParseFailed(ctx, doc.ID, task.ID, stage, start, errors.New("解析结果 parsedText 为空"))
	}

	textPath, err := s.Objects.UploadParsedText(ctx, task.ID, result.ParsedText)
	if err != nil {
		return s.markParseFailed(ctx, doc.ID, task.ID, stage, start, err)
	}
	if err := s.Records.ReplaceParseBlocks(ctx, doc.ID, task.ID, parseBlocks(result.Blocks)); err != nil {
		return s.markParseFailed(ctx, doc.ID, task.ID, stage, start, err)
	}
	if err := s.Records.MarkDocumentParsed(ctx, doc.ID, task.ID, textPath, result.CharCount, result.TokenCount); err != nil {
		return s.markParseFailed(ctx, doc.ID, task.ID, stage, start, err)
	}
	if err := s.Records.AppendTaskLog(ctx, TaskLog{
		TaskID:       task.ID,
		DocumentID:   doc.ID,
		StageType:    TaskStageContentParse,
		EventType:    LogEventComplete,
		LogLevel:     LogLevelInfo,
		OperatorType: OperatorTypeSystem,
		Content:      "文档解析完成。",
		DetailJSON:   fmt.Sprintf(`{"parseTextPath":%q,"charCount":%d,"tokenCount":%d,"blockCount":%d}`, textPath, result.CharCount, result.TokenCount, len(result.Blocks)),
	}); err != nil {
		return s.markParseFailed(ctx, doc.ID, task.ID, stage, start, err)
	}

	stage = TaskStageStrategy
	if err := s.Records.MarkTaskStage(ctx, task.ID, stage); err != nil {
		return s.markParseFailed(ctx, doc.ID, task.ID, stage, start, err)
	}
	if err := s.Records.AppendTaskLog(ctx, TaskLog{
		TaskID:       task.ID,
		DocumentID:   doc.ID,
		StageType:    TaskStageStrategy,
		EventType:    LogEventStart,
		LogLevel:     LogLevelInfo,
		OperatorType: OperatorTypeSystem,
		Content:      "开始分析解析结果并生成推荐策略。",
	}); err != nil {
		return s.markParseFailed(ctx, doc.ID, task.ID, stage, start, err)
	}

	draft := recommendStrategy(doc.FileType, result, s.LLMAvailable)
	planID, err := s.IDs.Next()
	if err != nil {
		return s.markParseFailed(ctx, doc.ID, task.ID, stage, start, err)
	}
	if err := s.Records.SaveRecommendedPlan(ctx, StrategyPlan{ParseTaskID: task.ID,
		ID:                  planID,
		DocumentID:          doc.ID,
		StrategySnapshot:    draft.Snapshot,
		RecommendReason:     draft.Reason,
		StructureLevel:      result.StructureLevel,
		ContentQualityLevel: result.ContentQualityLevel,
		Steps:               draft.Steps,
	}); err != nil {
		return s.markParseFailed(ctx, doc.ID, task.ID, stage, start, err)
	}
	if err := s.Records.MarkTaskSucceeded(ctx, task.ID, stage, start); err != nil {
		return s.markParseFailed(ctx, doc.ID, task.ID, stage, start, err)
	}
	if err := s.Records.AppendTaskLog(ctx, TaskLog{
		TaskID:       task.ID,
		DocumentID:   doc.ID,
		StageType:    TaskStageStrategy,
		EventType:    LogEventRecommend,
		LogLevel:     LogLevelInfo,
		OperatorType: OperatorTypeSystem,
		Content:      "系统已生成推荐策略。",
		DetailJSON:   fmt.Sprintf(`{"planId":"%d","strategySnapshot":%q}`, planID, draft.Snapshot),
	}); err != nil {
		return s.markParseFailed(ctx, doc.ID, task.ID, stage, start, err)
	}
	return s.completeAutoBuild(ctx, doc.ID, planID, task)
}

func (s *Service) completeAutoBuild(ctx context.Context, documentID, planID int64, task ParseTask) error {
	if task.ReusePlanID > 0 {
		if e := s.buildWithPublishedStrategy(ctx, documentID, planID, task.ReusePlanID); e != nil {
			return s.Records.AppendTaskLog(ctx, TaskLog{TaskID: task.ID, DocumentID: documentID, StageType: TaskStageStrategy, EventType: LogEventFailed, LogLevel: LogLevelError, OperatorType: OperatorTypeSystem, Content: "自动构建未提交，请在工作台重试。" + clipMessage(e.Error()), DetailJSON: "{}"})
		}
	}
	return nil
}

func (s *Service) markParseFailed(ctx context.Context, documentID, taskID int64, stage int, start time.Time, cause error) error {
	message := clipMessage(cause.Error())
	if err := s.Records.MarkDocumentFailed(ctx, documentID, message); err != nil {
		return err
	}
	if err := s.Records.MarkTaskFailed(ctx, taskID, stage, start, message); err != nil {
		return err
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
		Content:      "文档解析失败。",
		DetailJSON:   string(detail),
	}); err != nil {
		return err
	}
	return nil
}

func parseBlocks(blocks []ragtools.ParseBlock) []ParseBlock {
	saved := make([]ParseBlock, 0, len(blocks))
	for _, block := range blocks {
		if block.BlockNo <= 0 || strings.TrimSpace(block.BlockType) == "" {
			continue
		}
		saved = append(saved, ParseBlock{
			BlockNo:           block.BlockNo,
			BlockType:         block.BlockType,
			ParentBlockNo:     block.ParentBlockNo,
			SectionPath:       block.SectionPath,
			CanonicalPath:     block.CanonicalPath,
			PageNo:            block.PageNo,
			PageRange:         block.PageRange,
			BboxJSON:          block.BboxJSON,
			Text:              block.Text,
			ContentWithWeight: block.ContentWithWeight,
			TableHTML:         block.TableHTML,
			ImageCaption:      block.ImageCaption,
			MetadataJSON:      block.MetadataJSON,
		})
	}
	return saved
}

func clipMessage(message string) string {
	if utf8.RuneCountInString(message) <= 1000 {
		return message
	}
	return string([]rune(message)[:1000])
}

// fileTypeName 把文档表里的文件类型数字换成 Python 接口使用的名称。
func fileTypeName(fileType int) (string, error) {
	// 1 PDF，2 DOC，3 DOCX，4 TXT，5 MD，6 HTML，7 XLSX。
	switch fileType {
	case 1:
		return "PDF", nil
	case 2:
		return "DOC", nil
	case 3:
		return "DOCX", nil
	case 4:
		return "TXT", nil
	case 5:
		return "MD", nil
	case 6:
		return "HTML", nil
	case 7:
		return "XLSX", nil
	}
	return "", fmt.Errorf("document: 不支持的文件类型: %d", fileType)
}
