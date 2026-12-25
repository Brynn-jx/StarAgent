package indexing

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
)

// A cached split holds only old text and an ordinal. New page numbers,
// canonical paths and source IDs always come from this document revision.
type Piece struct {
	Seed int
	Text string
}
type SplitCache map[string][]Piece

func splitPolicy(parents, children []Step, opt Options, llm Splitter) string {
	var model, prompt string
	if containsStrategy(children, StrategyLLM) || containsStrategy(parents, StrategyLLM) {
		identified, ok := llm.(interface{ SplitNamespace() string })
		if !ok {
			return ""
		}
		model = identified.SplitNamespace()
		if model == "" {
			return ""
		}
		prompt = LLMPrompt(SplitRequest{Pipeline: PipelineParent}) + LLMPrompt(SplitRequest{Pipeline: PipelineChild})
	}
	return fingerprint([]any{"parent-split-v1", parents, children, opt, model, prompt})
}

func fingerprint(v any) string {
	encoded, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%x", sha256.Sum256(encoded))
}

func splitKey(policy string, parent Chunk, seeds []Chunk) string {
	if policy == "" {
		return ""
	}
	// Different paragraph boundaries can yield identical concatenated parent text.
	inputs := make([][2]string, len(seeds))
	for i, s := range seeds {
		inputs[i] = [2]string{s.SectionPath, s.Text}
	}
	return fingerprint([]any{policy, parent.SectionPath, parent.Text, inputs})
}

func restoreChildren(parent Chunk, seeds []Chunk, pieces []Piece) ([]Chunk, bool) {
	if len(pieces) == 0 {
		return nil, false
	}
	out := make([]Chunk, 0, len(pieces))
	for _, p := range pieces {
		if p.Seed == -1 && len(pieces) == 1 && p.Text == parent.Text {
			parent.Seed = -1
			return []Chunk{parent}, true
		}
		if p.Seed < 0 || p.Seed >= len(seeds) || p.Text == "" || !belongsToParent(seeds[p.Seed].Text, p.Text) || !belongsToParent(parent.Text, p.Text) {
			return nil, false
		}
		out = append(out, cloneChunk(seeds[p.Seed], p.Text))
	}
	return out, true
}
