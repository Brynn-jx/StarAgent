package modelclient

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// Embeddings is a separate OpenAI-compatible endpoint. A chat model is never
// silently used to embed documents.
type Embeddings struct {
	URL, Token, Model, Version string
	Dimensions                 int
}

func (e *Embeddings) Namespace() string {
	b, _ := json.Marshal([]any{e.URL, e.Model, e.Version, e.Dimensions})
	return string(b)
}
func (e *Embeddings) Embed(ctx context.Context, input []string) ([][]float32, error) {
	body, err := json.Marshal(map[string]any{"input": input, "model": e.Model})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", e.URL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if e.Token != "" {
		req.Header.Set("Authorization", "Bearer "+e.Token)
	}
	resp, err := (&http.Client{Timeout: 90 * time.Second}).Do(req)
	if err != nil {
		return nil, fmt.Errorf("向量服务连接失败")
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("向量服务返回 HTTP %d", resp.StatusCode)
	}
	var r struct {
		Data []struct {
			Index     int
			Embedding []float32
		}
	}
	if err = json.NewDecoder(io.LimitReader(resp.Body, 64<<20)).Decode(&r); err != nil {
		return nil, err
	}
	if len(r.Data) != len(input) {
		return nil, fmt.Errorf("向量服务返回条数不匹配")
	}
	out := make([][]float32, len(input))
	for _, d := range r.Data {
		if d.Index < 0 || d.Index >= len(input) || out[d.Index] != nil || len(d.Embedding) != e.Dimensions {
			return nil, fmt.Errorf("向量下标或维度错误")
		}
		valid := false
		for _, x := range d.Embedding {
			if x != 0 {
				valid = true
				break
			}
		}
		if !valid {
			return nil, fmt.Errorf("向量服务返回零向量")
		}
		out[d.Index] = d.Embedding
	}
	return out, nil
}
