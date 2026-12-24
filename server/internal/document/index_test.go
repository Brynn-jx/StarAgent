package document

import "testing"

func TestSplitPipelineStepsKeepsParentAndChildOrder(t *testing.T) {
	parents, children := splitPipelineSteps([]StrategyStepRecord{
		{PipelineType: "PARENT", StepNo: 1, StrategyType: 1},
		{PipelineType: "CHILD", StepNo: 1, StrategyType: 3},
		{PipelineType: "CHILD", StepNo: 2, StrategyType: 2},
	})
	if len(parents) != 1 || parents[0].StrategyType != 1 {
		t.Fatalf("parents=%v", parents)
	}
	if len(children) != 2 || children[0].StrategyType != 3 || children[1].StrategyType != 2 {
		t.Fatalf("children=%v", children)
	}
}

func TestToIndexBlocksKeepsSourceID(t *testing.T) {
	blocks := toIndexBlocks([]ParseBlock{{ID: 11, BlockNo: 1, BlockType: "TITLE", Text: "第一章"}})
	if len(blocks) != 1 || blocks[0].ID != 11 || blocks[0].Text != "第一章" {
		t.Fatalf("blocks=%v", blocks)
	}
}
