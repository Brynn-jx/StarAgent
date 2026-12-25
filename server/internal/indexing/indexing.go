// Package indexing 按已确认方案生成父块和子块。
package indexing

import (
	"context"
	"errors"
	"sort"
	"strings"
	"unicode/utf8"
)

const (
	StrategyStructure = 1
	StrategyRecursive = 2
	StrategySemantic  = 3
	StrategyLLM       = 4

	PipelineParent = "PARENT"
	PipelineChild  = "CHILD"
)

// Options 是切块长度和重叠配置。零值会回落到默认值。
type Options struct {
	ParentMaxChars    int
	ParentOverlap     int
	ParentSemanticMin int
	ParentSemanticMax int
	ChildRecursiveMax int
	ChildOverlap      int
	ChildSemanticMin  int
	ChildSemanticMax  int
	SemanticThreshold float64
	LLMMaxChars       int
}

// DefaultOptions 返回与当前方案一致的默认切块参数。
func DefaultOptions() Options {
	return Options{
		ParentMaxChars:    2200,
		ParentOverlap:     180,
		ParentSemanticMin: 480,
		ParentSemanticMax: 1600,
		ChildRecursiveMax: 800,
		ChildOverlap:      120,
		ChildSemanticMin:  240,
		ChildSemanticMax:  700,
		SemanticThreshold: 0.18,
		LLMMaxChars:       3500,
	}
}

func (o Options) withDefaults() Options {
	d := DefaultOptions()
	if o.ParentMaxChars <= 0 {
		o.ParentMaxChars = d.ParentMaxChars
	}
	if o.ParentOverlap < 0 {
		o.ParentOverlap = d.ParentOverlap
	}
	if o.ParentSemanticMin <= 0 {
		o.ParentSemanticMin = d.ParentSemanticMin
	}
	if o.ParentSemanticMax <= 0 {
		o.ParentSemanticMax = d.ParentSemanticMax
	}
	if o.ChildRecursiveMax <= 0 {
		o.ChildRecursiveMax = d.ChildRecursiveMax
	}
	if o.ChildOverlap < 0 {
		o.ChildOverlap = d.ChildOverlap
	}
	if o.ChildSemanticMin <= 0 {
		o.ChildSemanticMin = d.ChildSemanticMin
	}
	if o.ChildSemanticMax <= 0 {
		o.ChildSemanticMax = d.ChildSemanticMax
	}
	if o.SemanticThreshold <= 0 {
		o.SemanticThreshold = d.SemanticThreshold
	}
	if o.LLMMaxChars <= 0 {
		o.LLMMaxChars = d.LLMMaxChars
	}
	return o
}

// Block 是解析后的一个原始块。
type Block struct {
	ID            int64
	BlockNo       int
	BlockType     string
	SectionPath   string
	CanonicalPath string
	PageNo        *int
	PageRange     string
	Text          string
	TableHTML     string
	ImageCaption  string
}

// Step 是流水线中的一步。
type Step struct {
	StepNo       int
	StrategyType int
}

// SplitRequest 是一次大模型切块请求。
type SplitRequest struct {
	Pipeline string
	Text     string
	MinChars int
	MaxChars int
}

// Splitter 把一段文本交给大模型切块。
type Splitter interface {
	Split(ctx context.Context, req SplitRequest) ([]string, error)
}

// Chunk 是流水线中的一块文本。
type Chunk struct {
	// Seed is the ordinal of the current pipeline input, never a database ID.
	Seed           int
	Text           string
	SectionPath    string
	CanonicalPath  string
	SourceBlockIDs []int64
	PageRange      string
}

// ParentChunk 是一个父块及其子块。
type ParentChunk struct {
	SplitKey string
	Reused   bool
	Chunk
	Children []Chunk
}

// Build 按父块、子块流水线生成切块结果。子块文本会落在所属父块内部。
func Build(ctx context.Context, blocks []Block, parentSteps, childSteps []Step, opt Options, llm Splitter) ([]ParentChunk, error) {
	return BuildIncremental(ctx, blocks, parentSteps, childSteps, opt, llm, nil)
}

// BuildIncremental regenerates parents, reusing child boundaries from the active release.
func BuildIncremental(ctx context.Context, blocks []Block, parentSteps, childSteps []Step, opt Options, llm Splitter, previous SplitCache) ([]ParentChunk, error) {
	opt = opt.withDefaults()
	parentSteps = sortSteps(parentSteps)
	childSteps = sortSteps(childSteps)
	if len(parentSteps) == 0 {
		return nil, errors.New("当前方案缺少父块流水线，无法生成 Parent-Child 结构。")
	}
	if len(childSteps) == 0 {
		return nil, errors.New("当前方案缺少子块流水线，无法生成 Parent-Child 结构。")
	}
	ordered := cleanupBlocks(blocks)
	if len(ordered) == 0 {
		return nil, errors.New("当前文档没有可用于切块的结构化 blocks。")
	}

	byID := make(map[int64]Block, len(ordered))
	for _, b := range ordered {
		byID[b.ID] = b
	}
	parents, err := buildParents(ctx, ordered, parentSteps, opt, llm, byID)
	if err != nil {
		return nil, err
	}
	result := make([]ParentChunk, 0, len(parents))
	policy := splitPolicy(parentSteps, childSteps, opt, llm)
	for _, parent := range parents {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		seeds := childSeeds(parent, byID)
		for i := range seeds {
			seeds[i].Seed = i
		}
		key := splitKey(policy, parent, seeds)
		var children []Chunk
		var hit bool
		if key != "" {
			children, hit = restoreChildren(parent, seeds, previous[key])
		}
		if !hit {
			children, err = buildChildren(ctx, parent, seeds, childSteps, opt, llm)
			if err != nil {
				return nil, err
			}
		}
		result = append(result, ParentChunk{Chunk: parent, Children: children, SplitKey: key, Reused: hit})
	}
	if len(result) == 0 {
		return nil, errors.New("当前方案没有生成可用父块。")
	}
	return result, nil
}

func sortSteps(steps []Step) []Step {
	ordered := append([]Step(nil), steps...)
	sort.SliceStable(ordered, func(i, j int) bool {
		left, right := ordered[i].StepNo, ordered[j].StepNo
		if left <= 0 {
			left = int(^uint(0) >> 1)
		}
		if right <= 0 {
			right = int(^uint(0) >> 1)
		}
		return left < right
	})
	return ordered
}

func cleanupBlocks(blocks []Block) []Block {
	result := make([]Block, 0, len(blocks))
	for _, block := range blocks {
		if strings.TrimSpace(renderBlock(block)) == "" {
			continue
		}
		result = append(result, block)
	}
	sort.SliceStable(result, func(i, j int) bool {
		return result[i].BlockNo < result[j].BlockNo
	})
	return result
}

func runeLen(text string) int {
	return utf8.RuneCountInString(text)
}

func cloneChunk(source Chunk, text string) Chunk {
	source.Text = strings.TrimSpace(text)
	return source
}

func uniqueChunks(chunks []Chunk) []Chunk {
	type identity struct {
		seed                     int
		canonical, section, text string
	}
	seen := make(map[identity]struct{}, len(chunks))
	result := make([]Chunk, 0, len(chunks))
	for _, chunk := range chunks {
		text := strings.TrimSpace(chunk.Text)
		if text == "" {
			continue
		}
		key := identity{chunk.Seed, chunk.CanonicalPath, chunk.SectionPath, text}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		chunk.Text = text
		result = append(result, chunk)
	}
	return result
}
