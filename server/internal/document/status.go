package document

import (
	"strconv"
	"time"
)

func strconvFormat(id int64) string {
	return strconv.FormatInt(id, 10)
}

func taskTypeName(code int) string {
	switch code {
	case TaskTypeParseRoute:
		return "解析路由"
	case 2:
		return "构建索引"
	default:
		return ""
	}
}

func taskStatusName(code int) string {
	switch code {
	case TaskStatusNew:
		return "新建"
	case TaskStatusRunning:
		return "进行中"
	case TaskStatusSuccess:
		return "成功"
	case TaskStatusFailed:
		return "失败"
	case 5:
		return "已取消"
	default:
		return ""
	}
}

func stageView(code int) (string, string) {
	switch code {
	case TaskStageFileUpload:
		return "FILE_UPLOAD", "文件上传"
	case TaskStageContentParse:
		return "CONTENT_PARSE", "内容解析/OCR"
	case TaskStageStrategy:
		return "STRATEGY_ROUTE", "策略推荐"
	case 4:
		return "STRATEGY_CONFIRM", "等待人工确认"
	case TaskStageChunkExecute:
		return "CHUNK_EXECUTE", "切块执行"
	case TaskStageChunkPost:
		return "CHUNK_POST_PROCESS", "切块后处理"
	case 7:
		return "VECTORIZE", "向量化"
	case TaskStageStoreComplete:
		return "STORE_COMPLETE", "入库完成"
	case 9:
		return "KEYWORD_INDEX", "关键词索引"
	case 10:
		return "GRAPH_RAG", "GraphRAG"
	case 11:
		return "GRAPH_TYPED_INDEX", "GraphRAG 派生索引"
	case 12:
		return "RAPTOR", "RAPTOR"
	default:
		return "", ""
	}
}

func parseStatusName(code int) string {
	switch code {
	case 1:
		return "待解析"
	case ParseStatusParsing:
		return "解析中"
	case ParseStatusSuccess:
		return "解析成功"
	case ParseStatusFailed:
		return "解析失败"
	default:
		return ""
	}
}

func strategyStatusName(code int) string {
	switch code {
	case StrategyStatusWaiting:
		return "待推荐"
	case 2:
		return "已推荐"
	case 3:
		return "已确认"
	case 4:
		return "已失效"
	default:
		return ""
	}
}

func eventTypeName(code int) string {
	switch code {
	case LogEventStart:
		return "开始"
	case LogEventComplete:
		return "完成"
	case LogEventFailed:
		return "失败"
	case 4:
		return "推荐策略"
	case 5:
		return "用户调整"
	case 6:
		return "用户确认"
	default:
		return ""
	}
}

func logLevelName(code int) string {
	switch code {
	case LogLevelInfo:
		return "INFO"
	case 2:
		return "WARN"
	case LogLevelError:
		return "ERROR"
	default:
		return ""
	}
}

func indexStatusName(code int) string {
	switch code {
	case IndexStatusWaiting:
		return "待构建"
	case 2:
		return "构建中"
	case 3:
		return "索引完成"
	case 4:
		return "构建失败"
	default:
		return ""
	}
}

func formatTime(value time.Time) string {
	if value.IsZero() {
		return ""
	}
	return value.Format(time.RFC3339)
}

func parseMode(fileType int) string {
	switch fileType {
	case 4, 5, 6:
		return "LIGHT_TEXT"
	case 1, 2, 3, 7:
		return "ALIYUN_DOCMIND"
	default:
		return ""
	}
}
