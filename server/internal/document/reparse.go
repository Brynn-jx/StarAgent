package document

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"

	"staragent/server/internal/platform/kafka"
	"staragent/server/internal/ragtools"
)

var paragraphSplitter = regexp.MustCompile(`\n\s*\n+`)

// RecommendDocument 是重新推荐时需要的文档解析结果。
type RecommendDocument struct {
	ID              int64
	FileType        int
	ParseStatus     int
	StrategyStatus  int
	IndexStatus     int
	ParseTextPath   string
	CharCount       int
	LastParseTaskID int64
	CurrentPlanID   int64
}

// ParseRetryResult 是重新解析提交成功后返回给前端的数据。
type ParseRetryResult struct {
	DocumentID     string `json:"documentId"`
	TaskID         string `json:"taskId"`
	ParseStatus    int    `json:"parseStatus"`
	StrategyStatus int    `json:"strategyStatus"`
	IndexStatus    int    `json:"indexStatus"`
}

// Reparse 为已有文档重新创建解析任务，并再次投递解析消息。
func (s *Service) Reparse(ctx context.Context, documentID, operatorID int64) (ParseRetryResult, error) {
	if documentID <= 0 {
		return ParseRetryResult{}, &QueryError{Code: 20001, Message: "文档不存在"}
	}
	doc, err := s.Records.FindDocument(ctx, documentID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ParseRetryResult{}, &QueryError{Code: 20001, Message: "文档不存在"}
		}
		return ParseRetryResult{}, err
	}
	if doc.ParseStatus == ParseStatusParsing {
		return ParseRetryResult{}, &QueryError{Code: 20007, Message: "当前文档正在解析，请等待完成后再重新解析。"}
	}
	latest, err := s.Records.FindLatestParseTask(ctx, documentID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return ParseRetryResult{}, err
	}
	if latest.ID > 0 && (latest.TaskStatus == TaskStatusNew || latest.TaskStatus == TaskStatusRunning) {
		return ParseRetryResult{}, &QueryError{Code: 20007, Message: "当前文档正在解析，请等待完成后再重新解析。"}
	}

	taskID, err := s.IDs.Next()
	if err != nil {
		return ParseRetryResult{}, err
	}
	task := newParseTask(taskID, documentID, operatorID)
	task.RetryCount = 1
	if err := s.Records.CreateParseRetry(ctx, documentID, task); err != nil {
		return ParseRetryResult{}, err
	}
	if err := s.Queue.SendParseRoute(ctx, kafka.ParseRouteMessage{
		DocumentID: documentID,
		TaskID:     task.ID,
	}); err != nil {
		if e := s.Records.FailQueuedParse(context.WithoutCancel(ctx), documentID, task.ID); e != nil {
			return ParseRetryResult{}, e
		}
		return ParseRetryResult{}, err
	}
	return ParseRetryResult{
		DocumentID:     formatID(documentID),
		TaskID:         formatID(task.ID),
		ParseStatus:    ParseStatusParsing,
		StrategyStatus: StrategyStatusWaiting,
		IndexStatus:    IndexStatusWaiting,
	}, nil
}

// Rerecommend 用已经保存的解析结果，按当前规则重新生成推荐方案。
func (s *Service) Rerecommend(ctx context.Context, documentID, operatorID int64) (StrategyPlanQueryResult, error) {
	if documentID <= 0 {
		return StrategyPlanQueryResult{}, &QueryError{Code: 20001, Message: "文档不存在"}
	}
	doc, err := s.Records.FindRecommendDocument(ctx, documentID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return StrategyPlanQueryResult{}, &QueryError{Code: 20001, Message: "文档不存在"}
		}
		return StrategyPlanQueryResult{}, err
	}
	if doc.ParseStatus != ParseStatusSuccess {
		return StrategyPlanQueryResult{}, &QueryError{Code: 20004, Message: "当前文档还未完成解析，不能重新推荐。"}
	}
	if doc.IndexStatus == 2 {
		return StrategyPlanQueryResult{}, &QueryError{Code: 20008, Message: "索引构建执行中，暂时不能重新推荐。"}
	}
	if strings.TrimSpace(doc.ParseTextPath) == "" || doc.LastParseTaskID <= 0 {
		return StrategyPlanQueryResult{}, &QueryError{Code: 20009, Message: "当前文档缺少解析结果，请先重新解析。"}
	}

	parsedBytes, err := s.Objects.DownloadOriginal(ctx, doc.ParseTextPath)
	if err != nil {
		return StrategyPlanQueryResult{}, err
	}
	parsedText := string(parsedBytes)
	if strings.TrimSpace(parsedText) == "" {
		return StrategyPlanQueryResult{}, &QueryError{Code: 20009, Message: "当前文档缺少解析结果，请先重新解析。"}
	}
	blocks, err := s.Records.ListParseBlocks(ctx, documentID, doc.LastParseTaskID)
	if err != nil {
		return StrategyPlanQueryResult{}, err
	}

	result := parseResultFromStored(parsedText, doc.CharCount, blocks)
	draft := recommendStrategy(doc.FileType, result, s.LLMAvailable)
	planID, err := s.IDs.Next()
	if err != nil {
		return StrategyPlanQueryResult{}, err
	}
	if err := s.Records.SaveRecommendedPlan(ctx, StrategyPlan{ParseTaskID: doc.LastParseTaskID,
		ID:                  planID,
		DocumentID:          documentID,
		StrategySnapshot:    draft.Snapshot,
		RecommendReason:     draft.Reason,
		StructureLevel:      result.StructureLevel,
		ContentQualityLevel: result.ContentQualityLevel,
		Steps:               draft.Steps,
	}); err != nil {
		return StrategyPlanQueryResult{}, err
	}

	task, err := s.Records.FindLatestParseTask(ctx, documentID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return StrategyPlanQueryResult{}, err
	}
	if task.ID > 0 {
		if err := s.Records.AppendTaskLog(ctx, TaskLog{
			TaskID:       task.ID,
			DocumentID:   documentID,
			StageType:    TaskStageStrategy,
			EventType:    LogEventRecommend,
			LogLevel:     LogLevelInfo,
			OperatorType: OperatorTypeUser,
			OperatorID:   operatorID,
			Content:      "已按当前规则重新生成推荐策略。",
			DetailJSON:   fmt.Sprintf(`{"planId":"%d","strategySnapshot":%q}`, planID, draft.Snapshot),
		}); err != nil {
			return StrategyPlanQueryResult{}, err
		}
	}
	return s.QueryStrategyPlan(ctx, documentID)
}

func parseResultFromStored(parsedText string, charCount int, blocks []ParseBlock) ragtools.ParseResult {
	cleaned := cleanupParsedText(parsedText)
	paragraphs := splitParagraphs(cleaned)
	headingCount := 0
	for _, block := range blocks {
		if strings.EqualFold(strings.TrimSpace(block.BlockType), "TITLE") {
			headingCount++
		}
	}
	maxParagraphLength := 0
	for _, paragraph := range paragraphs {
		if n := utf8.RuneCountInString(paragraph); n > maxParagraphLength {
			maxParagraphLength = n
		}
	}
	if charCount <= 0 {
		charCount = utf8.RuneCountInString(parsedText)
	}
	return ragtools.ParseResult{
		ParsedText:          parsedText,
		CharCount:           charCount,
		HeadingCount:        headingCount,
		ParagraphCount:      len(paragraphs),
		MaxParagraphLength:  maxParagraphLength,
		StructureLevel:      structureLevelOf(headingCount, len(paragraphs)),
		ContentQualityLevel: contentQualityLevelOf(parsedText),
	}
}

func cleanupParsedText(text string) string {
	text = strings.ReplaceAll(text, "\r\n", "\n")
	text = strings.ReplaceAll(text, "\r", "\n")
	text = strings.ReplaceAll(text, "\x00", " ")
	text = strings.ReplaceAll(text, "\t", " ")
	return strings.TrimSpace(text)
}

func splitParagraphs(text string) []string {
	if text == "" {
		return nil
	}
	parts := paragraphSplitter.Split(text, -1)
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			result = append(result, part)
		}
	}
	return result
}

func structureLevelOf(headingCount, paragraphCount int) int {
	if headingCount >= 5 {
		return 3
	}
	if headingCount >= 2 {
		return 2
	}
	if paragraphCount >= 3 {
		return 1
	}
	return 0
}

func contentQualityLevelOf(text string) int {
	cleaned := strings.TrimSpace(text)
	if cleaned == "" || utf8.RuneCountInString(cleaned) < 20 {
		return 1
	}
	ratio := replacementRatio(cleaned)
	if ratio > 0.02 || utf8.RuneCountInString(cleaned) < 100 {
		return 1
	}
	if ratio > 0.005 || utf8.RuneCountInString(cleaned) < 500 {
		return 2
	}
	return 3
}
