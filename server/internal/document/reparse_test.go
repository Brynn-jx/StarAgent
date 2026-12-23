package document

import (
	"testing"

	"staragent/server/internal/ragtools"
)

func TestParseResultFromStoredRebuildsRecommendationStats(t *testing.T) {
	parsed := "第一章 系统目标\n\n本系统先解析文档。\n\n第二章 推荐规则\n\n如果文档有稳定结构，父块优先按章节切开。"
	blocks := []ParseBlock{
		{BlockNo: 1, BlockType: "TITLE", Text: "第一章 系统目标"},
		{BlockNo: 2, BlockType: "TEXT", Text: "本系统先解析文档。"},
		{BlockNo: 3, BlockType: "TITLE", Text: "第二章 推荐规则"},
		{BlockNo: 4, BlockType: "TEXT", Text: "如果文档有稳定结构，父块优先按章节切开。"},
	}
	result := parseResultFromStored(parsed, 0, blocks)
	if result.HeadingCount != 2 {
		t.Fatalf("headingCount = %d, want 2", result.HeadingCount)
	}
	if result.ParagraphCount != 4 {
		t.Fatalf("paragraphCount = %d, want 4", result.ParagraphCount)
	}
	if result.CharCount == 0 {
		t.Fatal("charCount should fall back to parsed text length")
	}
	draft := recommendStrategy(5, result, true)
	if got := pipelineTypes(draft.Steps, pipelineParent); !sameTypes(got, []int{strategyTypeStructure}) {
		t.Fatalf("parent types = %v", got)
	}
}

func TestRerecommendUsesStoredQualitySignals(t *testing.T) {
	parsed := stringsRepeat("这是一段没有标题也没有分段的长文本。", 60)
	result := parseResultFromStored(parsed, 0, []ParseBlock{{BlockNo: 1, BlockType: "TEXT", Text: parsed}})
	if qualityGood(result) {
		t.Fatal("stuck parsed text should be bad quality")
	}
	draft := recommendStrategy(4, ragtools.ParseResult{
		ParsedText:         result.ParsedText,
		CharCount:          result.CharCount,
		HeadingCount:       result.HeadingCount,
		ParagraphCount:     result.ParagraphCount,
		MaxParagraphLength: result.MaxParagraphLength,
	}, true)
	if got := pipelineTypes(draft.Steps, pipelineParent); !sameTypes(got, []int{strategyTypeLLM, strategyTypeRecursive}) {
		t.Fatalf("parent types = %v", got)
	}
}

func stringsRepeat(text string, count int) string {
	out := ""
	for i := 0; i < count; i++ {
		out += text
	}
	return out
}
