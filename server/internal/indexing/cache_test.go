package indexing

import (
	"context"
	"reflect"
	"testing"
)

type splitCounter struct {
	calls   int
	version string
}

func (c *splitCounter) SplitNamespace() string { return c.version }
func (c *splitCounter) Split(_ context.Context, r SplitRequest) ([]string, error) {
	c.calls++
	return []string{r.Text}, nil
}

func splitSnapshot(parents []ParentChunk) SplitCache {
	saved := SplitCache{}
	for _, p := range parents {
		if p.SplitKey == "" {
			continue
		}
		var parts []Piece
		for _, child := range p.Children {
			parts = append(parts, Piece{child.Seed, child.Text})
		}
		saved[p.SplitKey] = parts
	}
	return saved
}

func TestReuseChildSplitsByParent(t *testing.T) {
	opt := DefaultOptions()
	model := &splitCounter{version: "model-a"}
	steps := []Step{{StrategyType: StrategyStructure}}
	children := []Step{{StrategyType: StrategyLLM}}
	blocks := []Block{
		{ID: 1, BlockNo: 1, SectionPath: "A", Text: "重复", PageRange: "1"},
		{ID: 2, BlockNo: 2, SectionPath: "A", Text: "重复", PageRange: "2"},
		{ID: 3, BlockNo: 3, SectionPath: "B", Text: "500元", PageRange: "3"},
	}
	build := func(cache SplitCache) []ParentChunk {
		t.Helper()
		model.calls = 0
		parents, err := BuildIncremental(t.Context(), blocks, steps, children, opt, model, cache)
		if err != nil {
			t.Fatal(err)
		}
		return parents
	}
	first := build(nil)
	if model.calls != 3 || len(first) != 2 || len(first[0].Children) != 2 {
		t.Fatalf("initial %+v", first)
	}
	saved := splitSnapshot(first)
	blocks[2].Text = "1000元"
	blocks[0].ID, blocks[1].ID = 21, 22
	blocks[0].PageRange, blocks[1].PageRange = "7", "8"
	blocks[0].CanonicalPath = "moved"
	blocks[1].CanonicalPath = "second"
	blocks[2].BlockNo = 0
	second := build(saved)
	if model.calls != 1 || second[0].Reused || !second[1].Reused {
		t.Fatalf("calls %d parents %+v", model.calls, second)
	}
	for i, c := range second[1].Children {
		if len(c.SourceBlockIDs) != 1 || c.SourceBlockIDs[0] != blocks[i].ID || c.PageRange != blocks[i].PageRange || c.CanonicalPath != blocks[i].CanonicalPath {
			t.Fatalf("wrong citation %+v", c)
		}
	}
	cold := build(nil)
	for i := range second {
		second[i].Reused = false
	}
	if !reflect.DeepEqual(cold, second) {
		t.Fatalf("warm %+v cold %+v", second, cold)
	}
	saved = splitSnapshot(second)
	build(saved)
	if model.calls != 0 {
		t.Fatal("unchanged splits recomputed")
	}
	opt.ChildOverlap++
	build(saved)
	if model.calls != 3 {
		t.Fatal("stale options")
	}
	opt = DefaultOptions()
	model.version = "model-b"
	build(saved)
	if model.calls != 3 {
		t.Fatal("stale model")
	}
	model.version = "model-a"
	children = []Step{{StrategyType: StrategyRecursive}}
	for _, p := range build(saved) {
		if p.Reused {
			t.Fatal("stale strategy")
		}
	}
	children = []Step{{StrategyType: StrategyLLM}}
	saved[second[1].SplitKey][0].Seed = 100
	build(saved)
	if model.calls != 2 {
		t.Fatal("invalid ordinal did not trigger recompute")
	}
}

func TestSplitKeysRespectParagraphBoundaries(t *testing.T) {
	p := Chunk{Text: "a\n\nb"}
	one := splitKey("rules", p, []Chunk{p})
	two := splitKey("rules", p, []Chunk{{Text: "a"}, {Text: "b"}})
	if one == two {
		t.Fatal("ignored paragraph boundaries")
	}
	if splitPolicy(nil, []Step{{StrategyType: StrategyLLM}}, DefaultOptions(), rewriteSplitter{}) != "" {
		t.Fatal("unknown model should never reuse splits")
	}
}
