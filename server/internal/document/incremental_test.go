package document

import (
	"context"
	"testing"
)

type countingModel struct {
	version string
	count   int
}

func (m *countingModel) Namespace() string { return m.version }
func (m *countingModel) Embed(ctx context.Context, in []string) ([][]float32, error) {
	m.count += len(in)
	result := make([][]float32, len(in))
	for i := range result {
		result[i] = []float32{1, 2}
	}
	return result, nil
}
func TestIncrementalInputs(t *testing.T) {
	m := &countingModel{version: "v1"}
	e := Engine{Model: m}
	run := func(doc int64, old map[string]int, cache map[string]bool, chunks ...ChunkRecord) Publication {
		p := Publication{Doc: IndexDocument{ID: doc}, Chunks: chunks}
		if err := e.prepare(t.Context(), &p, old, cache); err != nil {
			t.Fatal(err)
		}
		return p
	}
	a, b := ChunkRecord{Text: "A"}, ChunkRecord{Text: "B"}
	first := run(10, nil, nil, a, a, b)
	if len(first.New) != 2 || m.count != 2 || first.Stats.Reused != 1 {
		t.Fatal(first.Stats)
	}
	ka, kb := first.Chunks[0].AssetID, first.Chunks[2].AssetID
	cache := map[string]bool{ka: true, kb: true}
	a.PageRange = "9-10"
	p := run(10, map[string]int{ka: 2, kb: 1}, cache, b, a, ChunkRecord{Text: "C"})
	if p.Stats.Added != 1 || p.Stats.Removed != 1 || p.Stats.Embedded != 1 || p.Stats.Reused != 2 || m.count != 3 {
		t.Fatal(p.Stats)
	}
	if run(10, nil, cache, ChunkRecord{Text: "A", SectionPath: "heading"}).Stats.Embedded != 1 {
		t.Fatal("heading ignored")
	}
	if run(11, nil, cache, a).Stats.Embedded != 1 {
		t.Fatal("cross-document key")
	}
	m.version = "v2"
	if run(10, nil, cache, a).Stats.Embedded != 1 {
		t.Fatal("stale model cache")
	}
}
