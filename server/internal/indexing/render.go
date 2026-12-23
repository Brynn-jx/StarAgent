package indexing

import (
	"strings"
)

func renderBlock(block Block) string {
	blockType := strings.ToUpper(strings.TrimSpace(block.BlockType))
	text := strings.TrimSpace(block.Text)
	if text == "" {
		text = strings.TrimSpace(block.ImageCaption)
	}
	if text == "" {
		text = strings.TrimSpace(block.TableHTML)
	}
	if text == "" {
		return ""
	}
	if blockType == "TITLE" && !strings.HasPrefix(text, "#") {
		return "# " + text
	}
	if blockType == "TABLE" && strings.TrimSpace(block.TableHTML) != "" && !strings.Contains(text, block.TableHTML) {
		return "[TABLE]\n" + text + "\n\n" + block.TableHTML
	}
	if (blockType == "IMAGE" || blockType == "FIGURE") && strings.TrimSpace(block.ImageCaption) != "" {
		return "[IMAGE]\n" + strings.TrimSpace(block.ImageCaption)
	}
	return text
}

func joinBlockTexts(blocks []Block) string {
	parts := make([]string, 0, len(blocks))
	for _, block := range blocks {
		text := renderBlock(block)
		if text == "" {
			continue
		}
		parts = append(parts, text)
	}
	return strings.Join(parts, "\n\n")
}

func blockIDs(blocks []Block) []int64 {
	ids := make([]int64, 0, len(blocks))
	for _, block := range blocks {
		if block.ID > 0 {
			ids = append(ids, block.ID)
		}
	}
	return ids
}

func firstPageRange(blocks []Block) string {
	for _, block := range blocks {
		if strings.TrimSpace(block.PageRange) != "" {
			return block.PageRange
		}
	}
	return ""
}

func commonSectionPath(blocks []Block) string {
	path := ""
	for _, block := range blocks {
		current := strings.TrimSpace(block.SectionPath)
		if current == "" {
			continue
		}
		if path == "" {
			path = current
			continue
		}
		if path != current {
			return path
		}
	}
	return path
}

func commonCanonicalPath(blocks []Block) string {
	for _, block := range blocks {
		if strings.TrimSpace(block.CanonicalPath) != "" {
			return block.CanonicalPath
		}
	}
	return ""
}

func compactText(text string) string {
	return strings.Join(strings.Fields(text), "")
}

func belongsToParent(parentText, childText string) bool {
	parentText = strings.TrimSpace(parentText)
	childText = strings.TrimSpace(childText)
	if parentText == "" || childText == "" {
		return false
	}
	if strings.Contains(parentText, childText) {
		return true
	}
	if index := strings.Index(childText, "\n"); index > 0 {
		rest := strings.TrimSpace(childText[index+1:])
		if rest != "" && strings.Contains(parentText, rest) {
			return true
		}
	}
	return strings.Contains(compactText(parentText), compactText(childText))
}

func idsCoveredByText(parentText string, blocks []Block) []int64 {
	ids := make([]int64, 0, len(blocks))
	for _, block := range blocks {
		text := renderBlock(block)
		if text == "" {
			continue
		}
		if strings.Contains(parentText, text) || strings.Contains(text, parentText) || strings.Contains(compactText(parentText), compactText(text)) {
			ids = append(ids, block.ID)
		}
	}
	return ids
}
