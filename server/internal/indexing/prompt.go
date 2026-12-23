package indexing

import (
	"fmt"
	"strings"
)

// LLMPrompt 按父块或子块生成大模型切块提示词。
func LLMPrompt(req SplitRequest) string {
	role := "子块用于检索召回。每一块只保留一个相对完整的意思，便于精确命中。"
	if strings.EqualFold(req.Pipeline, PipelineParent) {
		role = "父块用于回答阶段的上下文。每一块应保留较完整的论述和背景，不要切得太碎。"
	}
	minChars := req.MinChars
	maxChars := req.MaxChars
	if minChars <= 0 {
		minChars = 240
	}
	if maxChars <= 0 {
		maxChars = 800
	}
	return fmt.Sprintf(`你是 RAG 文档切块助手。
%s
请把下面文本切成若干片段，并严格返回 JSON 数组字符串。
要求：
1. 只能使用原文，不要改写、总结或补写。
2. 每个片段尽量语义完整。标题、表格、列表尽量保持完整。
3. 每个片段尽量不少于 %d 字，不超过 %d 字。单句本身超长时可以单独成块。
4. 片段必须按原文顺序排列，去掉空白后至少覆盖原文的 90%%。
5. 不要输出解释文字。
6. 返回格式示例：["片段1","片段2"]

文本如下：
%s`, role, minChars, maxChars, strings.TrimSpace(req.Text))
}
