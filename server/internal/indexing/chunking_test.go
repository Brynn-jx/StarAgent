package indexing

import (
	"context"
	"strings"
	"testing"
)

func TestOversizedBlockChildrenStayInsideParent(t *testing.T) {
	text := strings.Repeat("这是一段很长的原文内容。", 400)
	blocks := []Block{{
		ID:          11,
		BlockNo:     1,
		BlockType:   "TEXT",
		SectionPath: "第一章",
		Text:        text,
	}}
	parents, err := Build(context.Background(), blocks, []Step{{StepNo: 1, StrategyType: StrategyRecursive}}, []Step{{StepNo: 1, StrategyType: StrategyRecursive}}, DefaultOptions(), nil)
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	if len(parents) < 2 {
		t.Fatalf("parents = %d, want at least 2", len(parents))
	}
	for _, parent := range parents {
		if runeLen(parent.Text) > 2200 {
			t.Fatalf("parent length = %d, want <= 2200", runeLen(parent.Text))
		}
		if len(parent.Children) == 0 {
			t.Fatal("parent has no children")
		}
		for _, child := range parent.Children {
			if !belongsToParent(parent.Text, child.Text) {
				t.Fatalf("child escaped parent: parent=%q child=%q", parent.Text[:40], child.Text[:40])
			}
			if runeLen(child.Text) > 800+120 {
				t.Fatalf("child length = %d, want within recursive overlap bound", runeLen(child.Text))
			}
		}
	}
}

func TestStructureKeepsSectionTogether(t *testing.T) {
	blocks := []Block{
		{ID: 1, BlockNo: 1, BlockType: "TITLE", SectionPath: "章一", Text: "章一"},
		{ID: 2, BlockNo: 2, BlockType: "TEXT", SectionPath: "章一", Text: "章一正文。"},
		{ID: 3, BlockNo: 3, BlockType: "TITLE", SectionPath: "章二", Text: "章二"},
		{ID: 4, BlockNo: 4, BlockType: "TEXT", SectionPath: "章二", Text: "章二正文。"},
	}
	parents, err := Build(context.Background(), blocks, []Step{{StepNo: 1, StrategyType: StrategyStructure}}, []Step{{StepNo: 1, StrategyType: StrategyRecursive}}, DefaultOptions(), nil)
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	if len(parents) != 2 {
		t.Fatalf("parents = %d, want 2", len(parents))
	}
	if !strings.Contains(parents[0].Text, "章一正文") || strings.Contains(parents[0].Text, "章二正文") {
		t.Fatalf("first parent mixed sections: %q", parents[0].Text)
	}
}

func TestChildStructureDoesNotRepackBySection(t *testing.T) {
	blocks := []Block{
		{ID: 1, BlockNo: 1, BlockType: "TEXT", SectionPath: "章一", Text: "第一段。"},
		{ID: 2, BlockNo: 2, BlockType: "TEXT", SectionPath: "章一", Text: "第二段。"},
	}
	parents, err := Build(context.Background(), blocks, []Step{{StepNo: 1, StrategyType: StrategyStructure}}, []Step{{StepNo: 1, StrategyType: StrategyStructure}}, DefaultOptions(), nil)
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	if len(parents) != 1 {
		t.Fatalf("parents = %d, want 1", len(parents))
	}
	if len(parents[0].Children) != 2 {
		t.Fatalf("children = %d, want original blocks kept separately", len(parents[0].Children))
	}
}

func TestSemanticThenRecursiveKeepsChildrenInsideParent(t *testing.T) {
	blocks := []Block{
		{ID: 1, BlockNo: 1, BlockType: "TEXT", SectionPath: "主题", Text: "向量检索先找到相近的子块。然后再回到父块补充上下文。"},
		{ID: 2, BlockNo: 2, BlockType: "TEXT", SectionPath: "主题", Text: "今天天气很好，适合出门散步。公园里的花已经开了。"},
	}
	parents, err := Build(
		context.Background(),
		blocks,
		[]Step{{StepNo: 1, StrategyType: StrategyStructure}},
		[]Step{{StepNo: 1, StrategyType: StrategySemantic}, {StepNo: 2, StrategyType: StrategyRecursive}},
		DefaultOptions(),
		nil,
	)
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	for _, parent := range parents {
		for _, child := range parent.Children {
			if !belongsToParent(parent.Text, child.Text) {
				t.Fatalf("child escaped parent: %q", child.Text)
			}
		}
	}
}

func TestRecursiveOverlapAppliedOnce(t *testing.T) {
	paragraph := strings.Repeat("甲", 50)
	longParagraph := strings.Repeat("乙", 90)
	text := paragraph + "\n\n" + longParagraph + "\n\n" + paragraph
	chunks := recursiveSplit(text, 60, 10)
	if len(chunks) < 2 {
		t.Fatalf("chunks = %d, want multiple", len(chunks))
	}
	for _, chunk := range chunks {
		if runeLen(chunk) > 60 {
			t.Fatalf("chunk length = %d, want <= 60 after single overlap", runeLen(chunk))
		}
	}
}

func TestLLMRewriteFallsBackToSourceSlices(t *testing.T) {
	source := "第一句完整内容。第二句也要保留。"
	blocks := []Block{{ID: 1, BlockNo: 1, BlockType: "TEXT", SectionPath: "章", Text: source}}
	parents, err := Build(
		context.Background(),
		blocks,
		[]Step{{StepNo: 1, StrategyType: StrategyRecursive}},
		[]Step{{StepNo: 1, StrategyType: StrategyLLM}},
		DefaultOptions(),
		rewriteSplitter{},
	)
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	for _, child := range parents[0].Children {
		if strings.Contains(child.Text, "模型改写") {
			t.Fatalf("rewritten llm chunk kept: %q", child.Text)
		}
		if !belongsToParent(parents[0].Text, child.Text) {
			t.Fatalf("fallback child escaped parent: %q", child.Text)
		}
	}
}

type rewriteSplitter struct{}

func (rewriteSplitter) Split(context.Context, SplitRequest) ([]string, error) {
	return []string{"模型改写后的片段"}, nil
}

func TestLLMUsesPipelineBudgetAndKeepsSourceOrder(t *testing.T) {
	source := strings.Repeat("父块需要保留完整论述。", 80)
	blocks := []Block{{ID: 1, BlockNo: 1, BlockType: "TEXT", SectionPath: "章", Text: source}}
	parents, err := Build(
		context.Background(),
		blocks,
		[]Step{{StepNo: 1, StrategyType: StrategyRecursive}},
		[]Step{{StepNo: 1, StrategyType: StrategyLLM}},
		DefaultOptions(),
		budgetSplitter{},
	)
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	for _, child := range parents[0].Children {
		if runeLen(child.Text) > 800+120 {
			t.Fatalf("child length = %d, want within child budget", runeLen(child.Text))
		}
		if !belongsToParent(parents[0].Text, child.Text) {
			t.Fatalf("child escaped parent: %q", child.Text)
		}
	}
}

type budgetSplitter struct{}

func (budgetSplitter) Split(_ context.Context, req SplitRequest) ([]string, error) {
	if req.Pipeline != PipelineChild {
		return nil, errUnexpectedPipeline
	}
	if req.MaxChars != 800 {
		return nil, errUnexpectedBudget
	}
	return []string{req.Text}, nil
}

func TestLLMPromptDiffersByPipeline(t *testing.T) {
	parentPrompt := LLMPrompt(SplitRequest{Pipeline: PipelineParent, Text: "正文", MinChars: 480, MaxChars: 2200})
	childPrompt := LLMPrompt(SplitRequest{Pipeline: PipelineChild, Text: "正文", MinChars: 240, MaxChars: 800})
	if !strings.Contains(parentPrompt, "父块用于回答阶段的上下文") {
		t.Fatalf("parent prompt = %q", parentPrompt)
	}
	if !strings.Contains(childPrompt, "子块用于检索召回") {
		t.Fatalf("child prompt = %q", childPrompt)
	}
	if !strings.Contains(parentPrompt, "不超过 2200 字") || !strings.Contains(childPrompt, "不超过 800 字") {
		t.Fatal("prompt missing pipeline length budget")
	}
	if !strings.Contains(parentPrompt, "至少覆盖原文的 90%") || !strings.Contains(childPrompt, "至少覆盖原文的 90%") {
		t.Fatal("prompt missing coverage requirement")
	}
}

var (
	errUnexpectedPipeline = errString("unexpected pipeline")
	errUnexpectedBudget   = errString("unexpected budget")
)

type errString string

func (e errString) Error() string { return string(e) }

func TestLLMRequiresSplitter(t *testing.T) {
	blocks := []Block{{ID: 1, BlockNo: 1, BlockType: "TEXT", Text: "正文。"}}
	_, err := Build(context.Background(), blocks, []Step{{StepNo: 1, StrategyType: StrategyLLM}}, []Step{{StepNo: 1, StrategyType: StrategyRecursive}}, DefaultOptions(), nil)
	if err == nil {
		t.Fatal("Build() error = nil, want llm unavailable")
	}
}

func TestAcceptLLMChunksRequiresOrderAndCoverage(t *testing.T) {
	source := "第一段原文内容。第二段原文内容。第三段原文内容。第四段原文内容。"
	ordered := []string{"第一段原文内容。", "第二段原文内容。", "第三段原文内容。", "第四段原文内容。"}
	if got := acceptLLMChunks(source, ordered); len(got) != 4 {
		t.Fatalf("ordered chunks = %v, want 4 accepted parts", got)
	}
	if got := acceptLLMChunks(source, []string{"第四段原文内容。", "第三段原文内容。", "第二段原文内容。", "第一段原文内容。"}); got != nil {
		t.Fatalf("reverse order accepted: %v", got)
	}
	if got := acceptLLMChunks(source, []string{"第二段原文内容。", "第一段原文内容。", "第三段原文内容。", "第四段原文内容。"}); got != nil {
		t.Fatalf("swapped order accepted: %v", got)
	}
	if got := acceptLLMChunks(source, []string{"第一段原文内容。", "第一段原文内容。", "第一段原文内容。", "第一段原文内容。"}); got != nil {
		t.Fatalf("duplicated chunks accepted: %v", got)
	}
	if got := acceptLLMChunks(source, []string{"第一段原文内容。", "第二段原文内容。", "第一段原文内容。", "第二段原文内容。"}); got != nil {
		t.Fatalf("repeated first half accepted: %v", got)
	}
	if got := acceptLLMChunks(source, []string{"第一段原文内容。", "第三段原文内容。", "第四段原文内容。"}); got != nil {
		t.Fatalf("coverage below 90%% accepted: %v", got)
	}
	if got := acceptLLMChunks("AAAAAAAAAA", []string{"AAAAAAAAA"}); len(got) != 1 {
		t.Fatalf("90%% coverage = %v, want accepted", got)
	}
	if got := acceptLLMChunks("AAAAAAAAAA", []string{"AAAAAAAA"}); got != nil {
		t.Fatalf("80%% coverage accepted: %v", got)
	}
	spaced := "第一段原文内容。\n第二段原文内容。\n第三段原文内容。\n第四段原文内容。"
	if got := acceptLLMChunks(spaced, ordered); len(got) != 4 {
		t.Fatalf("whitespace-normalized ordered chunks = %v, want 4 accepted parts", got)
	}
}

func TestLLMReverseOrderFallsBackToSource(t *testing.T) {
	source := "第一段原文内容。第二段原文内容。第三段原文内容。第四段原文内容。"
	parents, err := Build(
		context.Background(),
		[]Block{{ID: 1, BlockNo: 1, BlockType: "TEXT", SectionPath: "章", Text: source}},
		[]Step{{StepNo: 1, StrategyType: StrategyRecursive}},
		[]Step{{StepNo: 1, StrategyType: StrategyLLM}},
		DefaultOptions(),
		fixedSplitter{parts: []string{"第四段原文内容。", "第三段原文内容。", "第二段原文内容。", "第一段原文内容。"}},
	)
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	if len(parents[0].Children) != 1 || parents[0].Children[0].Text != source {
		t.Fatalf("children = %#v, want fallback to original source", parents[0].Children)
	}
}

func TestLLMOrderedCoverageKeepsModelChunks(t *testing.T) {
	source := "第一段原文内容。第二段原文内容。第三段原文内容。第四段原文内容。"
	parts := []string{"第一段原文内容。", "第二段原文内容。", "第三段原文内容。", "第四段原文内容。"}
	parents, err := Build(
		context.Background(),
		[]Block{{ID: 1, BlockNo: 1, BlockType: "TEXT", SectionPath: "章", Text: source}},
		[]Step{{StepNo: 1, StrategyType: StrategyRecursive}},
		[]Step{{StepNo: 1, StrategyType: StrategyLLM}},
		DefaultOptions(),
		fixedSplitter{parts: parts},
	)
	if err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	if len(parents[0].Children) != 4 {
		t.Fatalf("children = %d, want 4 llm chunks", len(parents[0].Children))
	}
	for i, child := range parents[0].Children {
		if child.Text != parts[i] {
			t.Fatalf("child[%d] = %q, want %q", i, child.Text, parts[i])
		}
	}
}

type fixedSplitter struct {
	parts []string
}

func (s fixedSplitter) Split(context.Context, SplitRequest) ([]string, error) {
	return append([]string(nil), s.parts...), nil
}
