package manage

import (
	"encoding/json"
	"net/http"

	"staragent/server/internal/document"
	"staragent/server/internal/httpapi"
)

type indexBuildRequest struct {
	DocumentID flexID `json:"documentId"`
	PlanID     flexID `json:"planId"`
	OperatorID flexID `json:"operatorId"`
}

type chunkQueryRequest struct {
	DocumentID flexID `json:"documentId"`
	TaskID     flexID `json:"taskId"`
	PageNo     flexID `json:"pageNo"`
	PageSize   flexID `json:"pageSize"`
}

type chunkDetailRequest struct {
	DocumentID flexID `json:"documentId"`
	TaskID     flexID `json:"taskId"`
	ChunkID    flexID `json:"chunkId"`
}

// BuildIndex 处理 POST /manage/document/index/build。
func BuildIndex(service *document.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var request indexBuildRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			httpapi.Write(w, httpapi.SystemError())
			return
		}
		result, err := service.BuildIndex(r.Context(), int64(request.DocumentID), int64(request.PlanID), int64(request.OperatorID))
		writeQuery(w, result, err)
	}
}

// QueryIndexBuildProgress 处理 POST /manage/document/index/build/progress/query。
func QueryIndexBuildProgress(service *document.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var request progressRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			httpapi.Write(w, httpapi.SystemError())
			return
		}
		result, err := service.QueryIndexBuildProgress(r.Context(), int64(request.DocumentID), int64(request.TaskID), int64(request.SinceLogID), int(request.LogLimit))
		writeQuery(w, result, err)
	}
}

// QueryDocumentChunks 处理 POST /manage/document/chunk/query。
func QueryDocumentChunks(service *document.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var request chunkQueryRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			httpapi.Write(w, httpapi.SystemError())
			return
		}
		result, err := service.QueryDocumentChunks(r.Context(), int64(request.DocumentID), int64(request.TaskID), int(request.PageNo), int(request.PageSize))
		writeQuery(w, result, err)
	}
}

// QueryDocumentChunkDetail 处理 POST /manage/document/chunk/detail/query。
func QueryDocumentChunkDetail(service *document.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var request chunkDetailRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			httpapi.Write(w, httpapi.SystemError())
			return
		}
		result, err := service.QueryDocumentChunkDetail(r.Context(), int64(request.DocumentID), int64(request.TaskID), int64(request.ChunkID))
		writeQuery(w, result, err)
	}
}
