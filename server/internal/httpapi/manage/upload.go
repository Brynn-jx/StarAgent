package manage

import (
	"net/http"
	"encoding/json"
	"io"
	"errors"
	
	"staragent/server/internal/knowledge"
	"staragent/server/internal/httpapi"
	"staragent/server/internal/document"
)

// Upload 处理 POST /manage/document/upload，此路由需要登录 Token。
func Upload(service *document.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		file, meta, err := readUpload(r)
		if err != nil {
			httpapi.Write(w, httpapi.SystemError())
			return
		}
		result, err := service.Upload(r.Context(), file, meta)
		if err != nil {
			var uploadErr *document.UploadError
			if errors.As(err, &uploadErr) {
				httpapi.Write(w, httpapi.Fail(uploadErr.Code, uploadErr.Message))
				return
			}
			var knowledgeErr *knowledge.Error
			if errors.As(err, &knowledgeErr) {
				httpapi.Write(w, httpapi.Fail(knowledgeErr.Code, knowledgeErr.Message))
				return
			}
			httpapi.Write(w, httpapi.SystemError())
			return
		}
		httpapi.Write(w, httpapi.OKData(result))
	}
}

// readUpload 从 multipart 中读取 file 和 meta 两部分。
func readUpload(r *http.Request) (document.File, document.UploadMeta, error) {
	if err := r.ParseMultipartForm(32 << 20); err != nil {
		return document.File{}, document.UploadMeta{}, err
	}
	f, header, err := r.FormFile("file")
	if err != nil {
		return document.File{}, document.UploadMeta{}, err
	}
	defer f.Close()
	body, err := io.ReadAll(f)
	if err != nil {
		return document.File{}, document.UploadMeta{}, err
	}

	metaFile, _, err := r.FormFile("meta")
	if err != nil {
		return document.File{}, document.UploadMeta{}, err
	}
	defer metaFile.Close()
	raw, err := io.ReadAll(metaFile)
	if err != nil {
		return document.File{}, document.UploadMeta{}, err
	}
	var meta document.UploadMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return document.File{}, document.UploadMeta{}, err
	}

	return document.File{
		Name:        header.Filename,
		ContentType: header.Header.Get("Content-Type"),
		Bytes:       body,
	}, meta, nil
}
