package manage

import (
	"encoding/json"
	"net/http"

	"staragent/server/internal/document"
	"staragent/server/internal/httpapi"
)

type documentActionRequest struct {
	DocumentID flexID `json:"documentId"`
	OperatorID flexID `json:"operatorId"`
}

// Reparse 处理 POST /manage/document/parse/retry。
func Reparse(service *document.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var request documentActionRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			httpapi.Write(w, httpapi.SystemError())
			return
		}
		result, err := service.Reparse(r.Context(), int64(request.DocumentID), int64(request.OperatorID))
		writeQuery(w, result, err)
	}
}

// Rerecommend 处理 POST /manage/document/strategy/recommend。
func Rerecommend(service *document.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var request documentActionRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			httpapi.Write(w, httpapi.SystemError())
			return
		}
		result, err := service.Rerecommend(r.Context(), int64(request.DocumentID), int64(request.OperatorID))
		writeQuery(w, result, err)
	}
}
