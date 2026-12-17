package document

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"database/sql"
	"encoding/base64"

	"staragent/server/internal/ragtools"
	"staragent/server/internal/platform/kafka"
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

// 日志事件，写入 nexus_agent_document_task_log.event_type。
const (
	LogEventStart    = 1 // 阶段开始。
	LogEventComplete = 2 // 阶段完成。
	LogEventFailed   = 3 // 阶段失败。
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
}

// ParseTask 是解析时从任务表读出的字段。
type ParseTask struct {
	ID           int64
	DocumentID   int64
	TaskType     int
	TaskStatus   int
	CurrentStage int
}

// TaskLog 是解析过程中追加的一条任务日志。日志 ID 由存储层生成。
type TaskLog struct {
	TaskID       int64
	DocumentID   int64
	StageType    int
	EventType    int
	LogLevel     int
	OperatorType int
	Content      string
	DetailJSON   string
}

// HandleParseRoute 处理一条解析消息。消息里只有文档 ID 和任务 ID。 将整个解析流程串起来。
func (s *Service) HandleParseRoute(ctx context.Context, message kafka.ParseRouteMessage) error {
	// 1. FindDocument、FindTask。文档或任务不存在时直接返回。
	// 2. MarkTaskParsing：task_status=2，current_stage=2，写入 start_time。
	//    MarkDocumentParsing：parse_status 再次写成 2。
	// 3. AppendTaskLog：阶段 2，事件 1，级别 1，内容「开始解析文档内容。」
	// 4. Objects.DownloadOriginal，用文档行里的 object_name 下载原始字节。
	// 5. fileTypeName 把数字类型换成 PDF、DOCX 这种名称。
	//    Parser.Parse 把文件名、MIME、类型名称和 Base64 内容交给 Python。
	//    parsedText 为空时按失败处理。
	// 任一步失败：MarkDocumentFailed 写 parse_status=4 和 parse_error_msg，
	// MarkTaskFailed 写 task_status=4、finish_time、cost_millis 和 error_msg，
	// 再 AppendTaskLog 一条事件 3、级别 3 的失败日志。失败状态写完后返回 nil。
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

	start := time.Now()
	// 还没有改成进行中
	if err := s.Records.MarkTaskParsing(ctx, task.ID, start); err != nil {
		return err
	}
	// 改成了进行中，所以需要更新文档状态，改回来
	if err := s.Records.MarkDocumentParsing(ctx, doc.ID); err != nil {
		return markParseFailed(ctx, s, doc.ID, task.ID, start, err)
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
		return markParseFailed(ctx, s, doc.ID, task.ID, start, err)
	}

	body, err := s.Objects.DownloadOriginal(ctx, doc.ObjectName)
	if err != nil {
		return markParseFailed(ctx, s, doc.ID, task.ID, start, err)
	}
	fileType, err := fileTypeName(doc.FileType)
	if err != nil {
		return markParseFailed(ctx, s, doc.ID, task.ID, start, err)
	}
	result, err := s.Parser.Parse(ctx, ragtools.ParseRequest{
		FileName:      doc.OriginalFileName,
		MimeType:      doc.MimeType,
		FileType:      fileType,
		ContentBase64: base64.StdEncoding.EncodeToString(body),
	})
	if err != nil {
		return markParseFailed(ctx, s, doc.ID, task.ID, start, err)
	}
	if strings.TrimSpace(result.ParsedText) == "" {
		return markParseFailed(ctx, s, doc.ID, task.ID, start, errors.New("解析结果 parsedText 为空"))
	}

	textPath, err := s.Objects.UploadParsedText(ctx, doc.ID, result.ParsedText)
	if err != nil {
		return markParseFailed(ctx, s, doc.ID, task.ID, start, err)
	}
	if err := s.Records.MarkDocumentParsed(ctx, doc.ID, task.ID, textPath, result.CharCount, result.TokenCount); err != nil {
		return markParseFailed(ctx, s, doc.ID, task.ID, start, err)
	}
	if err := s.Records.AppendTaskLog(ctx, TaskLog{
		TaskID:       task.ID,
		DocumentID:   doc.ID,
		StageType:    TaskStageContentParse,
		EventType:    LogEventComplete,
		LogLevel:     LogLevelInfo,
		OperatorType: OperatorTypeSystem,
		Content:      "文档解析完成。",
		DetailJSON:   fmt.Sprintf(`{"parseTextPath":%q,"charCount":%d,"tokenCount":%d}`, textPath, result.CharCount, result.TokenCount),
	}); err != nil {
		return markParseFailed(ctx, s, doc.ID, task.ID, start, err)
	}
	return nil
}

func markParseFailed(ctx context.Context, s *Service, documentID, taskID int64, start time.Time, cause error) error {
	_ = s.Records.MarkDocumentFailed(ctx, documentID, cause.Error())
	_ = s.Records.MarkTaskFailed(ctx, taskID, TaskStageContentParse, start, cause.Error())
	_ = s.Records.AppendTaskLog(ctx, TaskLog{
		TaskID:       taskID,
		DocumentID:   documentID,
		StageType:    TaskStageContentParse,
		EventType:    LogEventFailed,
		LogLevel:     LogLevelError,
		OperatorType: OperatorTypeSystem,
		Content:      "文档解析失败。",
	})
	return nil
}

//internal/document/parse.go 里面这里哪来的Service这个东西呢？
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
