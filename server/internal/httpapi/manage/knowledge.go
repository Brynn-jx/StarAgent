package manage

import (
	"net/http"
	"strconv"

	"staragent/server/internal/httpapi"
	"staragent/server/internal/knowledge"
)

type KnowledgeBaseVO struct {
	ID       string `json:"id"`
	BaseName string `json:"baseName"`
}

func ListKnowledgeBases(catalog *knowledge.Catalog) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		bases, err := catalog.ListEnabled()
		if err != nil {
			httpapi.Write(w, httpapi.SystemError())
			return
		}
		items := make([]KnowledgeBaseVO, 0, len(bases))
		for _, base := range bases {
			items = append(items, KnowledgeBaseVO{
				ID:       strconv.FormatInt(base.ID, 10),
				BaseName: base.Name,
			})
		}
		httpapi.Write(w, httpapi.OKData(items))
	}
}