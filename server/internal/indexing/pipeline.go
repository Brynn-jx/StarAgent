package indexing

import (
	"context"
	"errors"
	"strings"
)

func buildParents(ctx context.Context, blocks []Block, steps []Step, opt Options, llm Splitter, byID map[int64]Block) ([]Chunk, error) {
	var seeds []Chunk
	remaining := steps
	if containsStrategy(steps, StrategyStructure) {
		seeds = buildStructureParents(blocks, opt)
		remaining = stripStrategy(steps, StrategyStructure)
	} else {
		seeds = buildWindowParents(blocks, opt.ParentMaxChars)
		if len(remaining) > 0 && remaining[0].StrategyType == StrategyRecursive {
			remaining = remaining[1:]
		}
	}
	for i := range seeds {
		seeds[i].Seed = i
	}
	parents := uniqueChunks(seeds)
	if len(remaining) > 0 {
		next, err := executePipeline(ctx, seeds, remaining, PipelineParent, opt, llm)
		if err != nil {
			return nil, err
		}
		parents = uniqueChunks(next)
		for i := range parents {
			// Refine provenance only within the original seed. Other sections may repeat the same sentence.
			source := make([]Block, 0, len(parents[i].SourceBlockIDs))
			for _, id := range parents[i].SourceBlockIDs {
				if b, ok := byID[id]; ok {
					source = append(source, b)
				}
			}
			if ids := idsCoveredByText(parents[i].Text, source); len(ids) > 0 {
				parents[i].SourceBlockIDs = ids
			}
		}
	}
	return parents, nil
}

func buildChildren(ctx context.Context, parent Chunk, seeds []Chunk, steps []Step, opt Options, llm Splitter) ([]Chunk, error) {
	remaining := stripStrategy(steps, StrategyStructure)
	var children []Chunk
	var err error
	if len(remaining) == 0 {
		children = seeds
	} else {
		children, err = executePipeline(ctx, seeds, remaining, PipelineChild, opt, llm)
		if err != nil {
			return nil, err
		}
	}
	kept := make([]Chunk, 0, len(children))
	for _, child := range uniqueChunks(children) {
		if belongsToParent(parent.Text, child.Text) {
			kept = append(kept, child)
		}
	}
	if len(kept) == 0 {
		parent.Seed = -1
		return []Chunk{parent}, nil
	}
	return kept, nil
}

func executePipeline(ctx context.Context, source []Chunk, steps []Step, pipeline string, opt Options, llm Splitter) ([]Chunk, error) {
	current := uniqueChunks(source)
	for _, step := range steps {
		var next []Chunk
		var err error
		switch step.StrategyType {
		case StrategyStructure:
			next = current
		case StrategyRecursive:
			next = applyRecursive(current, pipeline, opt)
		case StrategySemantic:
			next = applySemantic(current, pipeline, opt)
		case StrategyLLM:
			next, err = applyLLM(ctx, current, pipeline, opt, llm)
		default:
			next = current
		}
		if err != nil {
			return nil, err
		}
		current = uniqueChunks(next)
	}
	return current, nil
}

func applyRecursive(source []Chunk, pipeline string, opt Options) []Chunk {
	maxChars, overlap := opt.ChildRecursiveMax, opt.ChildOverlap
	if pipeline == PipelineParent {
		maxChars, overlap = opt.ParentMaxChars, opt.ParentOverlap
	}
	result := make([]Chunk, 0, len(source))
	for _, chunk := range source {
		for _, text := range recursiveSplit(chunk.Text, maxChars, overlap) {
			result = append(result, cloneChunk(chunk, text))
		}
	}
	return result
}

func applySemantic(source []Chunk, pipeline string, opt Options) []Chunk {
	minChars, maxChars := opt.ChildSemanticMin, opt.ChildSemanticMax
	if pipeline == PipelineParent {
		minChars, maxChars = opt.ParentSemanticMin, opt.ParentSemanticMax
	}
	result := make([]Chunk, 0, len(source))
	for _, chunk := range source {
		if runeLen(chunk.Text) <= minChars {
			result = append(result, chunk)
			continue
		}
		for _, text := range semanticSplit(chunk.Text, minChars, maxChars, opt.SemanticThreshold) {
			result = append(result, cloneChunk(chunk, text))
		}
	}
	return result
}

func applyLLM(ctx context.Context, source []Chunk, pipeline string, opt Options, llm Splitter) ([]Chunk, error) {
	if llm == nil {
		return nil, errors.New("当前切块方案包含大模型智能切块，但切块模型不可用。")
	}
	inputMax := opt.LLMMaxChars
	outputMin, outputMax, overlap := opt.ChildSemanticMin, opt.ChildRecursiveMax, opt.ChildOverlap
	if pipeline == PipelineParent {
		outputMin, outputMax, overlap = opt.ParentSemanticMin, opt.ParentMaxChars, opt.ParentOverlap
	}
	result := make([]Chunk, 0, len(source))
	for _, chunk := range source {
		pieces := []string{chunk.Text}
		if runeLen(chunk.Text) > inputMax {
			pieces = recursiveSplit(chunk.Text, inputMax, 0)
		}
		for _, piece := range pieces {
			parts, err := llm.Split(ctx, SplitRequest{
				Pipeline: pipeline,
				Text:     piece,
				MinChars: outputMin,
				MaxChars: outputMax,
			})
			if err != nil {
				return nil, err
			}
			accepted := acceptLLMChunks(piece, parts)
			if len(accepted) == 0 {
				accepted = recursiveSplit(piece, outputMax, overlap)
			}
			for _, text := range accepted {
				if runeLen(text) > outputMax {
					for _, splitText := range recursiveSplit(text, outputMax, overlap) {
						result = append(result, cloneChunk(chunk, splitText))
					}
					continue
				}
				result = append(result, cloneChunk(chunk, text))
			}
		}
	}
	return result, nil
}

const llmMinCoveragePercent = 90

func acceptLLMChunks(source string, parts []string) []string {
	result := make([]string, 0, len(parts))
	compactSource := compactText(source)
	searchFrom := 0
	covered := 0
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		compactPart := compactText(part)
		if compactPart == "" {
			continue
		}
		index := strings.Index(compactSource[searchFrom:], compactPart)
		if index < 0 {
			return nil
		}
		searchFrom += index + len(compactPart)
		covered += runeLen(compactPart)
		result = append(result, part)
	}
	if len(result) == 0 {
		return nil
	}
	sourceLen := runeLen(compactSource)
	if sourceLen == 0 || covered*100 < sourceLen*llmMinCoveragePercent {
		return nil
	}
	return result
}

func containsStrategy(steps []Step, strategyType int) bool {
	for _, step := range steps {
		if step.StrategyType == strategyType {
			return true
		}
	}
	return false
}

func stripStrategy(steps []Step, strategyType int) []Step {
	result := make([]Step, 0, len(steps))
	for _, step := range steps {
		if step.StrategyType == strategyType {
			continue
		}
		result = append(result, step)
	}
	return result
}
