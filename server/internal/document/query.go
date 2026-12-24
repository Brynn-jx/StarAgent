package document

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// QueryError 是查询接口可以直接展示给前端的失败。
type QueryError struct {
	Code    int
	Message string
}

func (e *QueryError) Error() string {
	return e.Message
}

// DocumentDetailSource 是详情页需要的文档字段。
type DocumentDetailSource struct {
	Revision, LastIndexTaskID int64
	ID                        int64
	Name                      string
	OriginalFileName          string
	FileType                  int
	MimeType                  string
	FileSize                  int64
	ParseStatus               int
	StrategyStatus            int
	IndexStatus               int
	ParseErrorMsg             string
	KnowledgeBaseID           int64
	KnowledgeBaseName         string
	CurrentPlanID             int64
	CreateTime                time.Time
}

// DocumentDetailResult 是详情页和任务日志弹窗读取的文档。
type DocumentDetailResult struct {
	EditTime             string    `json:"editTime,omitempty"`
	FileTypeName         string    `json:"fileTypeName,omitempty"`
	Revision             int64     `json:"revision"`
	LastIndexTaskID      string    `json:"lastIndexTaskId"`
	Releases             []Release `json:"releases"`
	ID                   string    `json:"id"`
	DocumentID           string    `json:"documentId"`
	DocumentName         string    `json:"documentName"`
	OriginalFileName     string    `json:"originalFileName"`
	FileType             int       `json:"fileType"`
	MimeType             string    `json:"mimeType"`
	FileSize             int64     `json:"fileSize"`
	ParseStatus          int       `json:"parseStatus"`
	ParseStatusName      string    `json:"parseStatusName"`
	StrategyStatus       int       `json:"strategyStatus"`
	StrategyStatusName   string    `json:"strategyStatusName"`
	IndexStatus          int       `json:"indexStatus"`
	IndexStatusName      string    `json:"indexStatusName"`
	ParseErrorMsg        string    `json:"parseErrorMsg"`
	KnowledgeBaseID      string    `json:"knowledgeBaseId"`
	KnowledgeBaseName    string    `json:"knowledgeBaseName"`
	LatestTaskID         string    `json:"latestTaskId"`
	LatestTaskType       int       `json:"latestTaskType"`
	LatestTaskTypeName   string    `json:"latestTaskTypeName"`
	LatestTaskStatus     int       `json:"latestTaskStatus"`
	LatestTaskStatusName string    `json:"latestTaskStatusName"`
	CurrentPlanID        string    `json:"currentPlanId"`
	CreateTime           string    `json:"createTime"`
}

// ProgressDocument 是进度查询需要的文档字段。
type ProgressDocument struct {
	ID             int64
	FileType       int
	ParseStatus    int
	StrategyStatus int
	IndexStatus    int
	ParseErrorMsg  string
	CurrentPlanID  int64
}

// ProgressTask 是进度查询和任务日志需要的任务字段。
type ProgressTask struct {
	ID           int64
	DocumentID   int64
	TaskType     int
	TaskStatus   int
	CurrentStage int
	ErrorMsg     string
}

// TaskLogRecord 是一条任务日志。
type TaskLogRecord struct {
	ID         int64
	TaskID     int64
	DocumentID int64
	StageType  int
	EventType  int
	LogLevel   int
	Content    string
	DetailJSON string
	CreateTime time.Time
}

// ProgressResult 是解析进度弹窗读取的数据。
type ProgressResult struct {
	DocumentID         string    `json:"documentId"`
	TaskID             string    `json:"taskId"`
	TaskType           int       `json:"taskType"`
	TaskTypeName       string    `json:"taskTypeName"`
	TaskStatus         int       `json:"taskStatus"`
	TaskStatusName     string    `json:"taskStatusName"`
	CurrentStage       int       `json:"currentStage"`
	CurrentStageName   string    `json:"currentStageName"`
	StageCode          string    `json:"stageCode"`
	StageLabel         string    `json:"stageLabel"`
	ParseStatus        int       `json:"parseStatus"`
	ParseStatusName    string    `json:"parseStatusName"`
	StrategyStatus     int       `json:"strategyStatus"`
	StrategyStatusName string    `json:"strategyStatusName"`
	ParseMode          string    `json:"parseMode"`
	PlanReady          bool      `json:"planReady"`
	ErrorMsg           string    `json:"errorMsg"`
	Running            bool      `json:"running"`
	LatestLogID        string    `json:"latestLogId"`
	TotalLogCount      int64     `json:"totalLogCount"`
	Logs               []LogView `json:"logs"`
}

// TaskLogResult 是任务日志弹窗读取的数据。
type TaskLogResult struct {
	TaskID           string    `json:"taskId"`
	DocumentID       string    `json:"documentId"`
	TaskType         int       `json:"taskType"`
	TaskTypeName     string    `json:"taskTypeName"`
	TaskStatus       int       `json:"taskStatus"`
	TaskStatusName   string    `json:"taskStatusName"`
	CurrentStage     int       `json:"currentStage"`
	CurrentStageName string    `json:"currentStageName"`
	ErrorMsg         string    `json:"errorMsg"`
	Total            int64     `json:"total"`
	Logs             []LogView `json:"logs"`
}

// LogView 是一条返回给前端的日志。
type LogView struct {
	ID            string `json:"id"`
	StageType     int    `json:"stageType"`
	StageTypeName string `json:"stageTypeName"`
	EventType     int    `json:"eventType"`
	EventTypeName string `json:"eventTypeName"`
	LogLevel      int    `json:"logLevel"`
	LogLevelName  string `json:"logLevelName"`
	Content       string `json:"content"`
	DetailJSON    string `json:"detailJson"`
	CreateTime    string `json:"createTime"`
}

// QueryDocumentDetail 读取文档和它最新的一条任务。
func (s *Service) QueryDocumentDetail(ctx context.Context, documentID int64) (DocumentDetailResult, error) {
	if documentID <= 0 {
		return DocumentDetailResult{}, &QueryError{Code: 20001, Message: "文档不存在"}
	}
	doc, err := s.Records.FindDocumentDetail(ctx, documentID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return DocumentDetailResult{}, &QueryError{Code: 20001, Message: "文档不存在"}
		}
		return DocumentDetailResult{}, err
	}
	task, err := s.Records.FindLatestTask(ctx, documentID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return DocumentDetailResult{}, err
	}
	releases, err := s.Records.Releases(ctx, documentID)
	if err != nil {
		return DocumentDetailResult{}, err
	}
	result := DocumentDetailResult{
		Revision: doc.Revision, LastIndexTaskID: formatID(doc.LastIndexTaskID), Releases: releases,
		ID:                 formatID(doc.ID),
		DocumentID:         formatID(doc.ID),
		DocumentName:       doc.Name,
		OriginalFileName:   doc.OriginalFileName,
		FileType:           doc.FileType,
		MimeType:           doc.MimeType,
		FileSize:           doc.FileSize,
		ParseStatus:        doc.ParseStatus,
		ParseStatusName:    parseStatusName(doc.ParseStatus),
		StrategyStatus:     doc.StrategyStatus,
		StrategyStatusName: strategyStatusName(doc.StrategyStatus),
		IndexStatus:        doc.IndexStatus,
		IndexStatusName:    indexStatusName(doc.IndexStatus),
		ParseErrorMsg:      doc.ParseErrorMsg,
		KnowledgeBaseID:    formatID(doc.KnowledgeBaseID),
		KnowledgeBaseName:  doc.KnowledgeBaseName,
		CurrentPlanID:      formatID(doc.CurrentPlanID),
		CreateTime:         formatTime(doc.CreateTime),
	}
	if task.ID > 0 {
		result.LatestTaskID = formatID(task.ID)
		result.LatestTaskType = task.TaskType
		result.LatestTaskTypeName = taskTypeName(task.TaskType)
		result.LatestTaskStatus = task.TaskStatus
		result.LatestTaskStatusName = taskStatusName(task.TaskStatus)
	}
	return result, nil
}

// QueryParseProgress 按文档和任务读取解析进度。
func (s *Service) QueryParseProgress(ctx context.Context, documentID, taskID, sinceLogID int64, logLimit int) (ProgressResult, error) {
	if documentID <= 0 {
		return ProgressResult{}, &QueryError{Code: 20001, Message: "文档不存在"}
	}
	doc, err := s.Records.FindProgressDocument(ctx, documentID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ProgressResult{}, &QueryError{Code: 20001, Message: "文档不存在"}
		}
		return ProgressResult{}, err
	}

	var task ProgressTask
	if taskID > 0 {
		task, err = s.Records.FindProgressTask(ctx, taskID)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ProgressResult{}, &QueryError{Code: 20001, Message: "解析路由任务不存在。"}
			}
			return ProgressResult{}, err
		}
		if task.DocumentID != doc.ID || task.TaskType != TaskTypeParseRoute {
			return ProgressResult{}, &QueryError{Code: 20001, Message: "解析路由任务不存在。"}
		}
	} else {
		task, err = s.Records.FindLatestParseTask(ctx, documentID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return ProgressResult{}, err
		}
	}

	limit := normalizeLogLimit(logLimit)
	logs := []TaskLogRecord{}
	var total int64
	if task.ID > 0 {
		total, err = s.Records.CountTaskLogs(ctx, task.ID)
		if err != nil {
			return ProgressResult{}, err
		}
		logs, err = s.Records.ListTaskLogs(ctx, task.ID, sinceLogID, limit)
		if err != nil {
			return ProgressResult{}, err
		}
	}
	return buildProgress(doc, task, logs, total), nil
}

// QueryTaskLogs 按任务分页读取日志。
func (s *Service) QueryTaskLogs(ctx context.Context, taskID int64, pageNo, pageSize int) (TaskLogResult, error) {
	if taskID <= 0 {
		return TaskLogResult{}, &QueryError{Code: 20001, Message: "任务不存在。"}
	}
	task, err := s.Records.FindProgressTask(ctx, taskID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return TaskLogResult{}, &QueryError{Code: 20001, Message: "任务不存在。"}
		}
		return TaskLogResult{}, err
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
	total, err := s.Records.CountTaskLogs(ctx, task.ID)
	if err != nil {
		return TaskLogResult{}, err
	}
	logs, err := s.Records.ListTaskLogsPage(ctx, task.ID, (pageNo-1)*pageSize, pageSize)
	if err != nil {
		return TaskLogResult{}, err
	}
	_, stageName := stageView(task.CurrentStage)
	return TaskLogResult{
		TaskID:           formatID(task.ID),
		DocumentID:       formatID(task.DocumentID),
		TaskType:         task.TaskType,
		TaskTypeName:     taskTypeName(task.TaskType),
		TaskStatus:       task.TaskStatus,
		TaskStatusName:   taskStatusName(task.TaskStatus),
		CurrentStage:     task.CurrentStage,
		CurrentStageName: stageName,
		ErrorMsg:         task.ErrorMsg,
		Total:            total,
		Logs:             toLogViews(logs),
	}, nil
}

func buildProgress(doc ProgressDocument, task ProgressTask, logs []TaskLogRecord, total int64) ProgressResult {
	stageCode, stageLabel := stageView(task.CurrentStage)
	errorMsg := task.ErrorMsg
	if errorMsg == "" {
		errorMsg = doc.ParseErrorMsg
	}
	result := ProgressResult{
		DocumentID:         formatID(doc.ID),
		TaskType:           task.TaskType,
		TaskTypeName:       taskTypeName(task.TaskType),
		TaskStatus:         task.TaskStatus,
		TaskStatusName:     taskStatusName(task.TaskStatus),
		CurrentStage:       task.CurrentStage,
		CurrentStageName:   stageLabel,
		StageCode:          stageCode,
		StageLabel:         stageLabel,
		ParseStatus:        doc.ParseStatus,
		ParseStatusName:    parseStatusName(doc.ParseStatus),
		StrategyStatus:     doc.StrategyStatus,
		StrategyStatusName: strategyStatusName(doc.StrategyStatus),
		ParseMode:          parseMode(doc.FileType),
		PlanReady:          doc.CurrentPlanID > 0,
		ErrorMsg:           errorMsg,
		Running:            task.ID > 0 && (task.TaskStatus == TaskStatusNew || task.TaskStatus == TaskStatusRunning),
		TotalLogCount:      total,
		Logs:               toLogViews(logs),
	}
	if task.ID > 0 {
		result.TaskID = formatID(task.ID)
	}
	if len(logs) > 0 {
		result.LatestLogID = formatID(logs[len(logs)-1].ID)
	}
	return result
}

func toLogViews(logs []TaskLogRecord) []LogView {
	views := make([]LogView, 0, len(logs))
	for _, log := range logs {
		_, stageName := stageView(log.StageType)
		views = append(views, LogView{
			ID:            formatID(log.ID),
			StageType:     log.StageType,
			StageTypeName: stageName,
			EventType:     log.EventType,
			EventTypeName: eventTypeName(log.EventType),
			LogLevel:      log.LogLevel,
			LogLevelName:  logLevelName(log.LogLevel),
			Content:       log.Content,
			DetailJSON:    log.DetailJSON,
			CreateTime:    formatTime(log.CreateTime),
		})
	}
	return views
}

func normalizeLogLimit(limit int) int {
	if limit <= 0 {
		return 60
	}
	if limit > 200 {
		return 200
	}
	return limit
}

func formatID(id int64) string {
	if id <= 0 {
		return ""
	}
	return strconvFormat(id)
}

type DocumentPage struct {
	PageNo   int                    `json:"pageNo"`
	PageSize int                    `json:"pageSize"`
	Total    int64                  `json:"total"`
	Records  []DocumentDetailResult `json:"records"`
}

func (s *Service) Page(ctx context.Context, keyword string, page, size int) (DocumentPage, error) {
	if page < 1 || page > 10000000 {
		page = 1
	}
	if size < 1 || size > 100 {
		size = 20
	}
	result := DocumentPage{PageNo: page, PageSize: size}
	var err error
	result.Records, result.Total, err = s.Records.ListDocuments(ctx, keyword, (page-1)*size, size)
	for i := range result.Records {
		r := &result.Records[i]
		r.ID = r.DocumentID
		r.FileTypeName, _ = fileTypeName(r.FileType)
		r.ParseStatusName = parseStatusName(r.ParseStatus)
		r.StrategyStatusName = strategyStatusName(r.StrategyStatus)
		r.IndexStatusName = indexStatusName(r.IndexStatus)
	}
	return result, err
}
