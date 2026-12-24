// Package elasticsearch maintains the keyword side of incremental retrieval.
package elasticsearch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"staragent/server/internal/document"
)

type Store struct{ url, token string }

func New(ctx context.Context, url, token string) (*Store, error) {
	s := &Store{strings.TrimRight(url, "/") + "/staragent-assets-v1", token}
	code, err := s.request(ctx, "HEAD", "", nil, nil)
	if code == 404 {
		_, err = s.request(ctx, "PUT", "", []byte(`{"mappings":{"properties":{"kb":{"type":"long"},"doc":{"type":"long"},"space":{"type":"keyword"},"body":{"type":"text"}}}}`), nil)
	}
	return s, err
}
func (s *Store) request(ctx context.Context, method, path string, b []byte, out any) (int, error) {
	req, err := http.NewRequestWithContext(ctx, method, s.url+path, bytes.NewReader(b))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	if s.token != "" {
		req.Header.Set("Authorization", "ApiKey "+s.token)
	}
	resp, err := (&http.Client{Timeout: 60 * time.Second}).Do(req)
	if err != nil {
		return 0, fmt.Errorf("全文检索连接失败")
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return resp.StatusCode, fmt.Errorf("全文检索 HTTP %d", resp.StatusCode)
	}
	if out != nil {
		err = json.NewDecoder(resp.Body).Decode(out)
	}
	return resp.StatusCode, err
}
func (s *Store) Name() string { return "elasticsearch:v1" }
func (s *Store) Put(ctx context.Context, kb, doc int64, space string, assets []document.Asset) error {
	for start := 0; start < len(assets); start += 500 {
		var b bytes.Buffer
		enc := json.NewEncoder(&b)
		batch := assets[start:min(len(assets), start+500)]
		for _, a := range batch {
			if err := enc.Encode(map[string]any{"index": map[string]string{"_id": a.ID}}); err != nil {
				return err
			}
			if err := enc.Encode(map[string]any{"kb": kb, "doc": doc, "space": space, "body": a.Input}); err != nil {
				return err
			}
		}
		var result struct {
			Errors bool
			Items  []json.RawMessage
		}
		if _, err := s.request(ctx, "POST", "/_bulk?refresh=wait_for", b.Bytes(), &result); err != nil {
			return err
		}
		if result.Errors || len(result.Items) != len(batch) {
			return fmt.Errorf("全文索引未完整写入")
		}
	}
	return nil
}
func (s *Store) Find(ctx context.Context, kb int64, q string, _ []float32, space string, n int) ([]string, error) {
	body, _ := json.Marshal(map[string]any{"size": n, "_source": false, "query": map[string]any{"bool": map[string]any{
		"filter": []any{map[string]any{"term": map[string]any{"kb": kb}}, map[string]any{"term": map[string]string{"space": space}}},
		"must":   map[string]any{"match": map[string]string{"body": q}},
	}}})
	var result struct {
		Hits struct {
			Hits []struct {
				ID string `json:"_id"`
			}
		}
	}
	if _, err := s.request(ctx, "POST", "/_search", body, &result); err != nil {
		return nil, err
	}
	ids := []string{}
	for _, h := range result.Hits.Hits {
		ids = append(ids, h.ID)
	}
	return ids, nil
}
func (s *Store) Prune(ctx context.Context, id int64, keep []string) error {
	filter := map[string]any{"filter": map[string]any{"term": map[string]int64{"doc": id}}}
	if len(keep) > 0 {
		filter["must_not"] = map[string]any{"ids": map[string]any{"values": keep}}
	}
	b, _ := json.Marshal(map[string]any{"query": map[string]any{"bool": filter}})
	var result struct{ Failures []json.RawMessage }
	_, err := s.request(ctx, "POST", "/_delete_by_query?refresh=true", b, &result)
	if err == nil && len(result.Failures) > 0 {
		return fmt.Errorf("清理全文索引失败")
	}
	return err
}
