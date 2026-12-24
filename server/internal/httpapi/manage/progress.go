package manage

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"staragent/server/internal/document"
	"staragent/server/internal/httpapi"
)

type flexID int64

func (id *flexID) UnmarshalJSON(data []byte) error {
	text := strings.TrimSpace(string(data))
	if text == "" || text == "null" {
		*id = 0
		return nil
	}
	if text[0] == '"' {
		raw, err := strconv.Unquote(text)
		if err != nil {
			return err
		}
		text = strings.TrimSpace(raw)
		if text == "" {
			*id = 0
			return nil
		}
	}
	value, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return err
	}
	*id = flexID(value)
	return nil
}

type progressRequest struct {
	DocumentID flexID `json:"documentId"`
	TaskID     flexID `json:"taskId"`
	SinceLogID flexID `json:"sinceLogId"`
	LogLimit   flexID `json:"logLimit"`
}

type detailRequest struct {
	DocumentID flexID `json:"documentId"`
}

type taskLogRequest struct {
	TaskID   flexID `json:"taskId"`
	PageNo   flexID `json:"pageNo"`
	PageSize flexID `json:"pageSize"`
}

// QueryParseProgress 处理 POST /manage/document/parse-route/progress/query。
func QueryParseProgress(service *document.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var request progressRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			httpapi.Write(w, httpapi.SystemError())
			return
		}
		result, err := service.QueryParseProgress(r.Context(), int64(request.DocumentID), int64(request.TaskID), int64(request.SinceLogID), int(request.LogLimit))
		writeQuery(w, result, err)
	}
}

// QueryDocumentDetail 处理 POST /manage/document/detail/query。
func QueryDocumentDetail(service *document.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var request detailRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			httpapi.Write(w, httpapi.SystemError())
			return
		}
		result, err := service.QueryDocumentDetail(r.Context(), int64(request.DocumentID))
		writeQuery(w, result, err)
	}
}

// QueryStrategyPlan 处理 POST /manage/document/strategy/plan/query。
func QueryStrategyPlan(service *document.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var request detailRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			httpapi.Write(w, httpapi.SystemError())
			return
		}
		result, err := service.QueryStrategyPlan(r.Context(), int64(request.DocumentID))
		writeQuery(w, result, err)
	}
}

// QueryTaskLogs 处理 POST /manage/document/task/log/query。
func QueryTaskLogs(service *document.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var request taskLogRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			httpapi.Write(w, httpapi.SystemError())
			return
		}
		result, err := service.QueryTaskLogs(r.Context(), int64(request.TaskID), int(request.PageNo), int(request.PageSize))
		writeQuery(w, result, err)
	}
}

func writeQuery(w http.ResponseWriter, data any, err error) {
	if err != nil {
		var uploadErr *document.UploadError
		if errors.As(err, &uploadErr) {
			httpapi.Write(w, httpapi.Fail(uploadErr.Code, uploadErr.Message))
			return
		}
		var queryErr *document.QueryError
		if errors.As(err, &queryErr) {
			httpapi.Write(w, httpapi.Fail(queryErr.Code, queryErr.Message))
			return
		}
		httpapi.Write(w, httpapi.SystemError())
		return
	}
	httpapi.Write(w, httpapi.OKData(data))
}
