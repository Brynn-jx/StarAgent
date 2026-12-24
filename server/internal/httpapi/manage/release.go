package manage

import (
	"encoding/json"
	"net/http"

	"staragent/server/internal/document"
	"staragent/server/internal/httpapi"
)

func Activate(s *document.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var v struct{ DocumentID, TaskID, ExpectedTaskID flexID }
		if json.NewDecoder(r.Body).Decode(&v) != nil || v.DocumentID <= 0 || v.TaskID <= 0 || v.ExpectedTaskID <= 0 {
			httpapi.Write(w, httpapi.Fail(10054, "请指定文档、目标版本及当前线上版本。"))
			return
		}
		err := s.Records.Activate(r.Context(), int64(v.DocumentID), int64(v.TaskID), int64(v.ExpectedTaskID), s.Engine.Namespace())
		writeQuery(w, true, err)
	}
}

func DeleteDocument(s *document.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var v detailRequest
		if json.NewDecoder(r.Body).Decode(&v) != nil || v.DocumentID <= 0 {
			httpapi.Write(w, httpapi.Fail(10054, "请指定文档。"))
			return
		}
		writeQuery(w, true, s.Records.DeleteDocument(r.Context(), int64(v.DocumentID)))
	}
}

func Search(s *document.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var v struct {
			KnowledgeBaseID, Limit flexID
			Query                  string
		}
		if json.NewDecoder(r.Body).Decode(&v) != nil {
			httpapi.Write(w, httpapi.Fail(10054, "检索请求格式错误。"))
			return
		}
		hits, err := s.Search(r.Context(), int64(v.KnowledgeBaseID), v.Query, int(v.Limit))
		writeQuery(w, hits, err)
	}
}

func DocumentPage(s *document.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var v struct {
			PageNo, PageSize flexID
			Keyword          string
		}
		if json.NewDecoder(r.Body).Decode(&v) != nil {
			httpapi.Write(w, httpapi.Fail(10054, "分页请求格式错误。"))
			return
		}
		page, err := s.Page(r.Context(), v.Keyword, int(v.PageNo), int(v.PageSize))
		writeQuery(w, page, err)
	}
}
