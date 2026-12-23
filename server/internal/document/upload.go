package document

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"staragent/server/internal/knowledge"
	"staragent/server/internal/platform/id"
	"staragent/server/internal/platform/kafka"
	"staragent/server/internal/platform/objectstore"
	"staragent/server/internal/ragtools"
)

const (
	CodeStorageFailed     = 20010 // 原文件写入 MinIO 失败。
	CodeEmptyFile         = 20003 // 文件内容为空。
	CodeUnsupportedType   = 20002 // 文件类型不支持。
	ParseStatusParsing    = 2     // 上传后文档进入解析中。
	StrategyStatusWaiting = 1     // 上传后策略仍待推荐。
	IndexStatusWaiting    = 1     // 上传后索引仍待构建。
	TaskTypeParseRoute    = 1     // 当前任务是解析路由。
	TaskStatusNew         = 1     // 任务已创建但尚未运行。
	TaskStageFileUpload   = 1     // 任务当前阶段是文件上传。
)

// UploadMeta 是前端 meta 中的文档说明。
type UploadMeta struct {
	DocumentName    string `json:"documentName"`    // 展示名称，为空时使用原始文件名。
	OperatorID      string `json:"operatorId"`      // 操作人 ID，前端以字符串提交。
	KnowledgeBaseID string `json:"knowledgeBaseId"` // 所属知识库 ID，前端以字符串提交。
	MetadataJSON    string `json:"metadataJson"`    // 可选的文档级 JSON 元数据。
}

// File 是一次上传的原始文件。
type File struct {
	Name        string // 原始文件名，用于识别类型和展示。
	ContentType string // 浏览器提供的 MIME 类型。
	Bytes       []byte // 文件内容。
}

// Document 是上传时要写入的文档记录。
type Document struct {
	ID                int64
	Name              string
	OriginalFileName  string
	FileType          int
	MimeType          string
	FileSize          int64
	BucketName        string
	ObjectName        string
	ObjectURL         string
	ParseStatus       int
	StrategyStatus    int
	IndexStatus       int
	KnowledgeBaseID   int64
	KnowledgeBaseName string
	MetadataJSON      string
}

// Task 是伴随文档创建的解析任务。
type Task struct {
	ID           int64
	DocumentID   int64
	TaskType     int
	TaskStatus   int
	CurrentStage int
	OperatorID   int64
	RetryCount   int
}

// UploadResult 是上传成功后返回给前端的数据。
type UploadResult struct {
	DocumentID     string `json:"documentId"`
	TaskID         string `json:"taskId"`
	DocumentName   string `json:"documentName"`
	ParseStatus    int    `json:"parseStatus"`
	StrategyStatus int    `json:"strategyStatus"`
	IndexStatus    int    `json:"indexStatus"`
}

// UploadError 表示可直接展示给前端的上传失败。
type UploadError struct {
	Code    int
	Message string
}

func (e *UploadError) Error() string {
	return e.Message
}

// Repository 保存上传产生的文档和任务，并供解析流程读取和更新这些记录。
type Repository interface {
	SaveDocumentTaskLog(ctx context.Context, doc Document, task Task) error
	FindDocument(ctx context.Context, documentID int64) (ParseDocument, error)
	FindTask(ctx context.Context, taskID int64) (ParseTask, error)
	MarkDocumentParsing(ctx context.Context, documentID int64) error
	MarkTaskParsing(ctx context.Context, taskID int64, start time.Time) error
	AppendTaskLog(ctx context.Context, entry TaskLog) error
	MarkDocumentFailed(ctx context.Context, documentID int64, message string) error
	MarkTaskFailed(ctx context.Context, taskID int64, stage int, start time.Time, message string) error
	FindProgressDocument(ctx context.Context, documentID int64) (ProgressDocument, error)
	FindDocumentDetail(ctx context.Context, documentID int64) (DocumentDetailSource, error)
	FindProgressTask(ctx context.Context, taskID int64) (ProgressTask, error)
	FindLatestParseTask(ctx context.Context, documentID int64) (ProgressTask, error)
	FindLatestTask(ctx context.Context, documentID int64) (ProgressTask, error)
	ListTaskLogs(ctx context.Context, taskID, sinceLogID int64, limit int) ([]TaskLogRecord, error)
	CountTaskLogs(ctx context.Context, taskID int64) (int64, error)
	ListTaskLogsPage(ctx context.Context, taskID int64, offset, limit int) ([]TaskLogRecord, error)
	MarkDocumentParsed(ctx context.Context, documentID, taskID int64, textPath string, charCount, tokenCount int) error
	MarkTaskStage(ctx context.Context, taskID int64, stage int) error
	MarkTaskSucceeded(ctx context.Context, taskID int64, stage int, start time.Time) error
	ReplaceParseBlocks(ctx context.Context, documentID, taskID int64, blocks []ParseBlock) error
	SaveRecommendedPlan(ctx context.Context, plan StrategyPlan) error
	FindStrategyDocument(ctx context.Context, documentID int64) (StrategyDocument, error)
	FindStrategyPlan(ctx context.Context, planID int64) (StrategyPlanRecord, error)
	ListStrategySteps(ctx context.Context, planID int64) ([]StrategyStepRecord, error)
	ConfirmExistingPlan(ctx context.Context, write ConfirmPlanWrite) error
	SaveAdjustedPlan(ctx context.Context, write AdjustedPlanWrite) error
	FindRecommendDocument(ctx context.Context, documentID int64) (RecommendDocument, error)
	ListParseBlocks(ctx context.Context, documentID, taskID int64) ([]ParseBlock, error)
	CreateParseRetry(ctx context.Context, documentID int64, task Task) error
}

// Service 按上传、入库、投递消息的顺序处理文档。
type Service struct {
	IDs          *id.Generator       // 生成文档 ID 和任务 ID。
	Knowledge    *knowledge.Catalog  // 确认知识库存在且可用。
	Objects      *objectstore.Client // 保存原始文件。
	Records      Repository          // 保存文档和任务，并在解析时更新它们。
	Queue        *kafka.Publisher    // 事务提交后投递解析消息。
	Parser       *ragtools.Client    // 把原始文件交给 Python 解析服务。
	LLMAvailable bool                // 切块模型已配置时，推荐策略可以使用大模型智能切块。
}

// New 组装上传和解析所需的依赖。
func New(ids *id.Generator, knowledge *knowledge.Catalog, objects *objectstore.Client, records Repository, queue *kafka.Publisher, parser *ragtools.Client, llmAvailable bool) *Service {
	return &Service{IDs: ids, Knowledge: knowledge, Objects: objects, Records: records, Queue: queue, Parser: parser, LLMAvailable: llmAvailable}
}

// Upload 校验文件，保存原件和记录，并在提交后投递解析任务。
func (s *Service) Upload(ctx context.Context, file File, meta UploadMeta) (UploadResult, error) {
	if err := validateFile(file); err != nil {
		return UploadResult{}, err
	}

	knowledgeBaseID, err := parseRequiredID(meta.KnowledgeBaseID)
	if err != nil {
		return UploadResult{}, err
	}
	base, err := s.Knowledge.RequireEnabled(knowledgeBaseID)
	if err != nil {
		return UploadResult{}, err
	}
	if strings.TrimSpace(meta.MetadataJSON) != "" && !json.Valid([]byte(meta.MetadataJSON)) {
		return UploadResult{}, &UploadError{Code: 10054, Message: "metadataJson 格式非法。"}
	}

	documentID, err := s.IDs.Next()
	if err != nil {
		return UploadResult{}, err
	}
	// 上传到 MinIO
	stored, err := s.Objects.UploadOriginal(ctx, documentID, file.Name, file.ContentType, file.Bytes)
	if err != nil {
		return UploadResult{}, &UploadError{Code: CodeStorageFailed, Message: "文件存储失败"}
	}

	saved := false
	defer func() {
		if saved {
			return
		}
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.Objects.RemoveOriginal(cleanupCtx, stored)
	}()

	taskID, err := s.IDs.Next()
	if err != nil {
		return UploadResult{}, err
	}
	operatorID, err := parseOptionalID(meta.OperatorID)
	if err != nil {
		return UploadResult{}, err
	}
	fileType, err := fileTypeOf(file.Name)
	if err != nil {
		return UploadResult{}, err
	}

	doc := newDocument(documentID, file, meta, fileType, base, stored)
	task := newParseTask(taskID, doc.ID, operatorID)
	if err := s.Records.SaveDocumentTaskLog(ctx, doc, task); err != nil {
		return UploadResult{}, err
	}
	saved = true
	if err := s.Queue.SendParseRoute(ctx, kafka.ParseRouteMessage{
		DocumentID: doc.ID,
		TaskID:     task.ID,
	}); err != nil {
		return UploadResult{}, err
	}

	return UploadResult{
		DocumentID:     strconv.FormatInt(doc.ID, 10),
		TaskID:         strconv.FormatInt(task.ID, 10),
		DocumentName:   doc.Name,
		ParseStatus:    doc.ParseStatus,
		StrategyStatus: doc.StrategyStatus,
		IndexStatus:    doc.IndexStatus,
	}, nil
}

// validateFile 拒绝空文件、缺失文件名和不支持的扩展名。
func validateFile(file File) error {
	if len(file.Bytes) == 0 {
		return &UploadError{Code: CodeEmptyFile, Message: "文件内容为空"}
	}
	if strings.TrimSpace(file.Name) == "" {
		return &UploadError{Code: CodeUnsupportedType, Message: "文件名缺失"}
	}
	_, err := fileTypeOf(file.Name)
	return err
}

func fileTypeOf(name string) (int, error) {
	switch strings.ToLower(filepath.Ext(name)) {
	case ".pdf":
		return 1, nil
	case ".doc":
		return 0, &UploadError{Code: CodeUnsupportedType, Message: "DOC 解析未启用，请先转为 DOCX 后上传。"}
	case ".docx":
		return 3, nil
	case ".txt":
		return 4, nil
	case ".md":
		return 5, nil
	case ".html", ".htm":
		return 6, nil
	case ".xlsx":
		return 7, nil
	default:
		return 0, &UploadError{Code: CodeUnsupportedType, Message: "文件类型不支持"}
	}
}

func parseRequiredID(raw string) (int64, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, &UploadError{Code: 10054, Message: "knowledgeBaseId不能为空。"}
	}
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 {
		return 0, &UploadError{Code: 10054, Message: "id 格式非法。"}
	}
	return id, nil
}

func parseOptionalID(raw string) (int64, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, nil
	}
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 {
		return 0, &UploadError{Code: 10054, Message: "id 格式非法。"}
	}
	return id, nil
}

func newDocument(id int64, file File, meta UploadMeta, fileType int, base knowledge.Base, stored objectstore.StoredObject) Document {
	name := file.Name
	if strings.TrimSpace(meta.DocumentName) != "" {
		name = strings.TrimSpace(meta.DocumentName)
	}
	return Document{
		ID:                id,
		Name:              name,
		OriginalFileName:  file.Name,
		FileType:          fileType,
		MimeType:          file.ContentType,
		FileSize:          int64(len(file.Bytes)),
		BucketName:        stored.BucketName,
		ObjectName:        stored.ObjectName,
		ObjectURL:         stored.ObjectURL,
		ParseStatus:       ParseStatusParsing,
		StrategyStatus:    StrategyStatusWaiting,
		IndexStatus:       IndexStatusWaiting,
		KnowledgeBaseID:   base.ID,
		KnowledgeBaseName: base.Name,
		MetadataJSON:      meta.MetadataJSON,
	}
}

func newParseTask(id, documentID, operatorID int64) Task {
	return Task{
		ID:           id,
		DocumentID:   documentID,
		TaskType:     TaskTypeParseRoute,
		TaskStatus:   TaskStatusNew,
		CurrentStage: TaskStageFileUpload,
		OperatorID:   operatorID,
		RetryCount:   0,
	}
}
