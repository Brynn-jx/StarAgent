package document

import (
	"strings"
	"testing"

	"staragent/server/internal/ragtools"
)

func TestRecommendParentUsesStructureThenRecursiveWhenLong(t *testing.T) {
	draft := recommendStrategy(5, ragtools.ParseResult{
		CharCount:           3000,
		HeadingCount:        3,
		StructureLevel:      2,
		ParagraphCount:      8,
		MaxParagraphLength:  400,
		ContentQualityLevel: 3,
		ParsedText:          "完整正文",
	}, false)
	if got := pipelineTypes(draft.Steps, pipelineParent); !sameTypes(got, []int{strategyTypeStructure, strategyTypeRecursive}) {
		t.Fatalf("parent types = %v", got)
	}
}

func TestRecommendParentUsesLLMWhenLowQualityAndModelAvailable(t *testing.T) {
	draft := recommendStrategy(4, ragtools.ParseResult{
		CharCount:           1200,
		HeadingCount:        0,
		StructureLevel:      1,
		ParagraphCount:      1,
		MaxParagraphLength:  1200,
		ContentQualityLevel: 1,
		ParsedText:          "质量偏低的长文本",
	}, true)
	if got := pipelineTypes(draft.Steps, pipelineParent); !sameTypes(got, []int{strategyTypeLLM, strategyTypeRecursive}) {
		t.Fatalf("parent types = %v", got)
	}
	if got := pipelineTypes(draft.Steps, pipelineChild); !sameTypes(got, []int{strategyTypeLLM, strategyTypeRecursive}) {
		t.Fatalf("child types = %v", got)
	}
}

func TestRecommendDoesNotUseLLMWhenModelUnavailable(t *testing.T) {
	draft := recommendStrategy(4, ragtools.ParseResult{
		CharCount:           1200,
		HeadingCount:        0,
		StructureLevel:      1,
		ParagraphCount:      1,
		MaxParagraphLength:  1200,
		ContentQualityLevel: 1,
		ParsedText:          "质量偏低的长文本",
	}, false)
	if got := pipelineTypes(draft.Steps, pipelineParent); !sameTypes(got, []int{strategyTypeRecursive}) {
		t.Fatalf("parent types = %v", got)
	}
	if got := pipelineTypes(draft.Steps, pipelineChild); !sameTypes(got, []int{strategyTypeRecursive}) {
		t.Fatalf("child types = %v", got)
	}
}

func TestRecommendChildUsesSemanticThenRecursive(t *testing.T) {
	draft := recommendStrategy(5, ragtools.ParseResult{
		CharCount:           1600,
		HeadingCount:        4,
		StructureLevel:      2,
		ParagraphCount:      6,
		MaxParagraphLength:  300,
		ContentQualityLevel: 3,
		ParsedText:          "结构清楚的正文",
	}, true)
	if got := pipelineTypes(draft.Steps, pipelineChild); !sameTypes(got, []int{strategyTypeSemantic, strategyTypeRecursive}) {
		t.Fatalf("child types = %v", got)
	}
}

func TestStableStructureUsesHeadingCount(t *testing.T) {
	stable := ragtools.ParseResult{HeadingCount: 2, ParagraphCount: 4, CharCount: 900, ParsedText: "有两个标题的正文"}
	if !hasStableStructure(2, stable) {
		t.Fatal("two headings should count as stable structure")
	}
	if !hasStableStructure(4, stable) {
		t.Fatal("TXT with two headings should count as stable structure")
	}
	if hasStableStructure(1, ragtools.ParseResult{HeadingCount: 1, ParagraphCount: 8, CharCount: 2000, ParsedText: "只有一个标题"}) {
		t.Fatal("one heading should not count as stable structure")
	}
	if !hasStableStructure(7, ragtools.ParseResult{HeadingCount: 0}) {
		t.Fatal("XLSX should count as stable structure")
	}
}

func TestQualitySeparatesReadabilityFromStructure(t *testing.T) {
	shortClean := ragtools.ParseResult{CharCount: 80, ParagraphCount: 1, HeadingCount: 0, ParsedText: "这是一段干净的短文本。"}
	if !qualityGood(shortClean) {
		t.Fatal("short clean text should be good quality")
	}
	noHeading := ragtools.ParseResult{CharCount: 1200, ParagraphCount: 4, HeadingCount: 0, ParsedText: "第一段。\n\n第二段。\n\n第三段。\n\n第四段。"}
	if !qualityGood(noHeading) {
		t.Fatal("readable text without headings should be good quality")
	}
	if hasStableStructure(4, noHeading) {
		t.Fatal("text without headings should not have stable structure")
	}
	stuck := ragtools.ParseResult{CharCount: 1200, ParagraphCount: 1, HeadingCount: 3, ParsedText: strings.Repeat("粘连正文", 200)}
	if qualityGood(stuck) {
		t.Fatal("long text with one paragraph should be bad quality")
	}
	garbled := ragtools.ParseResult{CharCount: 200, ParagraphCount: 4, HeadingCount: 2, ParsedText: strings.Repeat("\uFFFD", 5) + strings.Repeat("正常文字", 20)}
	if qualityGood(garbled) {
		t.Fatal("text with too many replacement characters should be bad quality")
	}
	if qualityGood(ragtools.ParseResult{CharCount: 0, ParagraphCount: 0, ParsedText: "   "}) {
		t.Fatal("empty parsed text should be bad quality")
	}
}

func TestRecommendStructuredBadQualityUsesLLMOnChild(t *testing.T) {
	draft := recommendStrategy(5, ragtools.ParseResult{
		CharCount:          1200,
		HeadingCount:       3,
		ParagraphCount:     1,
		MaxParagraphLength: 1200,
		ParsedText:         strings.Repeat("粘连正文", 200),
	}, true)
	if got := pipelineTypes(draft.Steps, pipelineParent); !sameTypes(got, []int{strategyTypeStructure}) {
		t.Fatalf("parent types = %v", got)
	}
	if got := pipelineTypes(draft.Steps, pipelineChild); !sameTypes(got, []int{strategyTypeLLM, strategyTypeRecursive}) {
		t.Fatalf("child types = %v", got)
	}
}

func pipelineTypes(steps []StrategyStep, pipeline string) []int {
	types := make([]int, 0)
	for _, step := range steps {
		if step.PipelineType == pipeline {
			types = append(types, step.StrategyType)
		}
	}
	return types
}

func sameTypes(got, want []int) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}
