package document

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"staragent/server/internal/indexing"
)

var ErrRevisionConflict = &UploadError{Code: 20007, Message: "文档版本已变化或正在处理，请刷新后重试。"}

type UploadState struct {
	UploadResult
	Hash       string
	ObjectName string
	FileType   int
}

type RevisionStore interface {
	ParentSplits(context.Context, int64, int64) (indexing.SplitCache, error)
	UploadState(context.Context, int64, int64) (UploadState, error)
	UpdateMetadata(context.Context, int64, int64, int64, string) error
	FailQueuedParse(context.Context, int64, int64) error
	LockDocument(context.Context, int64) (func(), error)
	Inventory(context.Context, int64, int64) (map[string]int, map[string]bool, error)
	Publish(context.Context, Publication) error
	Releases(context.Context, int64) ([]Release, error)
	Activate(context.Context, int64, int64, int64, string) error
	DeleteDocument(context.Context, int64) error
	SearchActive(context.Context, int64, string, []string, int) ([]Hit, error)
}

type Release struct {
	ParentCount   int    `json:"parentCount"`
	ParentsReused int    `json:"parentsReused"`
	TaskID        string `json:"taskId"`
	Revision      int64  `json:"revision"`
	Active        bool   `json:"active"`
	Added         int    `json:"added"`
	Removed       int    `json:"removed"`
	Reused        int    `json:"reused"`
	Embedded      int    `json:"embedded"`
	Created       string `json:"created"`
}
type Asset struct {
	ID     string
	Input  string
	Vector []float32
}
type Publication struct {
	Doc            IndexDocument
	TaskID, PlanID int64
	Start          time.Time
	Namespace      string
	Parents        []ParentBlockRecord
	Chunks         []ChunkRecord
	New            []Asset
	Stats          Release
}
type Hit struct {
	DocumentID string `json:"documentId"`
	TaskID     string `json:"taskId"`
	ChunkID    string `json:"chunkId"`
	Text       string `json:"text"`
	Section    string `json:"section"`
	Page       string `json:"page"`
	AssetID    string `json:"-"`
}

type Embedder interface {
	Namespace() string
	Embed(context.Context, []string) ([][]float32, error)
}
type Projection interface {
	Name() string
	Put(context.Context, int64, int64, string, []Asset) error
	Find(context.Context, int64, string, []float32, string, int) ([]string, error)
	Prune(context.Context, int64, []string) error
}
type Engine struct {
	Model   Embedder
	Targets []Projection
}

func digest(parts ...string) string {
	data, _ := json.Marshal(parts)
	return fmt.Sprintf("%x", sha256.Sum256(data))
}
func (e Engine) Namespace() string {
	keys := []string{"section-text-v1"}
	if e.Model != nil {
		keys = append(keys, e.Model.Namespace())
	}
	for _, target := range e.Targets {
		keys = append(keys, target.Name())
	}
	return digest(keys...)
}

// Diff uses a multiset so repeated paragraphs retain independent citations.
// Positions, task IDs and page numbers are deliberately excluded from the model input.
func (e Engine) prepare(ctx context.Context, p *Publication, old map[string]int, cached map[string]bool) error {
	p.Namespace = e.Namespace()
	seen := map[string]bool{}
	for i := range p.Chunks {
		c := &p.Chunks[i]
		input := c.Text
		if c.SectionPath != "" {
			input = c.SectionPath + "\n" + input
		}
		key := digest(formatID(p.Doc.ID), p.Namespace, input)
		c.AssetID = key
		c.ContentWithWeight = input
		c.VectorStatus = 1
		if e.Model != nil {
			c.VectorStatus = 3
		}
		if old[key] > 0 {
			old[key]--
		} else {
			p.Stats.Added++
		}
		if cached[key] || seen[key] {
			p.Stats.Reused++
			continue
		}
		seen[key] = true
		p.New = append(p.New, Asset{ID: key, Input: input})
	}
	for _, count := range old {
		p.Stats.Removed += count
	}
	if e.Model != nil {
		for start := 0; start < len(p.New); start += 32 {
			batch := p.New[start:min(start+32, len(p.New))]
			input := make([]string, len(batch))
			for i, a := range batch {
				input[i] = a.Input
			}
			vectors, err := e.Model.Embed(ctx, input)
			if err != nil {
				return err
			}
			if len(vectors) != len(batch) {
				return fmt.Errorf("向量数量与输入不一致")
			}
			for i, v := range vectors {
				if len(v) == 0 {
					return fmt.Errorf("模型返回了空向量")
				}
				batch[i].Vector = v
				p.Stats.Embedded++
			}
		}
	}
	// Immutable keys are invisible until MySQL publishes the matching manifest.
	if len(p.New) > 0 {
		for _, target := range e.Targets {
			if err := target.Put(ctx, p.Doc.KnowledgeBaseID, p.Doc.ID, p.Namespace, p.New); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Service) Search(ctx context.Context, base int64, q string, limit int) ([]Hit, error) {
	q = strings.TrimSpace(q)
	if q == "" || base <= 0 {
		return nil, &QueryError{Code: 10054, Message: "请选择知识库并输入检索内容。"}
	}
	if _, err := s.Knowledge.RequireEnabled(base); err != nil {
		return nil, err
	}
	if limit < 1 || limit > 100 {
		limit = 10
	}
	if len(s.Engine.Targets) == 0 {
		return s.Records.SearchActive(ctx, base, q, nil, limit)
	}
	var vector []float32
	if s.Engine.Model != nil {
		v, err := s.Engine.Model.Embed(ctx, []string{q})
		if err != nil {
			return nil, err
		}
		if len(v) != 1 || len(v[0]) == 0 {
			return nil, fmt.Errorf("查询向量为空")
		}
		vector = v[0]
	}
	// Overfetch because staging and retained versions may also match external searches.
	for n := limit * 3; ; n = min(3000, n*3) {
		var ranks [][]string
		more := false
		for _, t := range s.Engine.Targets {
			ids, err := t.Find(ctx, base, q, vector, s.Engine.Namespace(), n)
			if err != nil {
				return nil, err
			}
			more = more || len(ids) == n
			ranks = append(ranks, ids)
		}
		seen := map[string]bool{}
		keys := []string{}
		for i := 0; i < n; i++ {
			for _, rank := range ranks {
				if i < len(rank) && !seen[rank[i]] {
					keys = append(keys, rank[i])
					seen[rank[i]] = true
				}
			}
		}
		hits, err := s.Records.SearchActive(ctx, base, q, keys, limit)
		if err != nil || len(hits) >= limit || !more || n == 3000 {
			return hits, err
		}
	}
}

// An opted-in replacement reuses the serving strategy through the normal
// validation and confirmation path, including its stale-plan checks.
func (s *Service) buildWithPublishedStrategy(ctx context.Context, id, base, previous int64) error {
	steps, err := s.Records.ListStrategySteps(ctx, previous)
	if err != nil {
		return err
	}
	req := StrategyConfirmRequest{DocumentID: id, BasePlanID: base}
	for _, step := range steps {
		entry := StrategyConfirmStep{StepNo: step.StepNo, StrategyType: step.StrategyType}
		switch step.PipelineType {
		case pipelineParent:
			req.ParentSteps = append(req.ParentSteps, entry)
		case pipelineChild:
			req.ChildSteps = append(req.ChildSteps, entry)
		}
	}
	result, err := s.ConfirmStrategy(ctx, req)
	if err != nil {
		return err
	}
	plan, err := parseRequiredID(result.PlanID)
	if err != nil {
		return err
	}
	_, err = s.BuildIndex(ctx, id, plan, 0)
	return err
}
