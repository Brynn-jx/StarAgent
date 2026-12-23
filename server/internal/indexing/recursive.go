package indexing

import (
	"regexp"
	"strings"
)

var (
	paragraphSplitter = regexp.MustCompile(`\n\s*\n`)
	sentenceSplitter  = regexp.MustCompile(`[。！？!?；;\.]`)
)

func recursiveSplit(text string, maxChars, overlapChars int) []string {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil
	}
	if maxChars <= 0 {
		return []string{text}
	}
	if runeLen(text) <= maxChars {
		return []string{text}
	}
	if parts := splitParagraphs(text); len(parts) > 1 {
		return mergeAndSplit(parts, maxChars, overlapChars)
	}
	if parts := splitLines(text); len(parts) > 1 {
		return mergeAndSplit(parts, maxChars, overlapChars)
	}
	if parts := splitSentences(text); len(parts) > 1 {
		return mergeAndSplit(parts, maxChars, overlapChars)
	}
	return fixedWindows(text, maxChars, overlapChars)
}

func mergeAndSplit(parts []string, maxChars, overlapChars int) []string {
	result := make([]string, 0, len(parts))
	raw := make([]string, 0, len(parts))
	flushRaw := func() {
		if len(raw) == 0 {
			return
		}
		result = append(result, applyOverlap(raw, maxChars, overlapChars)...)
		raw = raw[:0]
	}

	var current strings.Builder
	flushCurrent := func() {
		text := strings.TrimSpace(current.String())
		if text != "" {
			raw = append(raw, text)
		}
		current.Reset()
	}

	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if runeLen(part) > maxChars {
			flushCurrent()
			flushRaw()
			result = append(result, recursiveSplit(part, maxChars, overlapChars)...)
			continue
		}
		nextLen := runeLen(part)
		if current.Len() > 0 {
			nextLen += runeLen(current.String()) + 1
		}
		if current.Len() > 0 && nextLen > maxChars {
			flushCurrent()
		}
		if current.Len() > 0 {
			current.WriteByte('\n')
		}
		current.WriteString(part)
	}
	flushCurrent()
	flushRaw()
	return result
}

func applyOverlap(chunks []string, maxChars, overlapChars int) []string {
	if len(chunks) == 0 || overlapChars <= 0 {
		return chunks
	}
	result := make([]string, 0, len(chunks))
	for index, current := range chunks {
		current = strings.TrimSpace(current)
		if current == "" {
			continue
		}
		if index == 0 {
			result = append(result, current)
			continue
		}
		previous := chunks[index-1]
		prefix := overlapPrefix(previous, current, maxChars, overlapChars)
		if prefix == "" {
			result = append(result, current)
			continue
		}
		result = append(result, prefix+"\n"+current)
	}
	return result
}

func overlapPrefix(previous, current string, maxChars, overlapChars int) string {
	previous = strings.TrimSpace(previous)
	current = strings.TrimSpace(current)
	if previous == "" || current == "" {
		return ""
	}
	allowed := overlapChars
	remain := maxChars - runeLen(current) - 1
	if remain < allowed {
		allowed = remain
	}
	if allowed <= 0 {
		return ""
	}
	runes := []rune(previous)
	if len(runes) > allowed {
		runes = runes[len(runes)-allowed:]
	}
	return strings.TrimSpace(string(runes))
}

func fixedWindows(text string, maxChars, overlapChars int) []string {
	runes := []rune(text)
	if maxChars <= 0 || len(runes) == 0 {
		return nil
	}
	step := maxChars - overlapChars
	if step < 1 {
		step = 1
	}
	result := make([]string, 0, len(runes)/step+1)
	for start := 0; start < len(runes); start += step {
		end := start + maxChars
		if end > len(runes) {
			end = len(runes)
		}
		piece := strings.TrimSpace(string(runes[start:end]))
		if piece != "" {
			result = append(result, piece)
		}
		if end >= len(runes) {
			break
		}
	}
	return result
}

func splitParagraphs(text string) []string {
	return splitByRegexp(text, paragraphSplitter)
}

func splitLines(text string) []string {
	parts := strings.Split(text, "\n")
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			result = append(result, part)
		}
	}
	return result
}

func splitSentences(text string) []string {
	indexes := sentenceSplitter.FindAllStringIndex(text, -1)
	if len(indexes) == 0 {
		text = strings.TrimSpace(text)
		if text == "" {
			return nil
		}
		return []string{text}
	}
	result := make([]string, 0, len(indexes)+1)
	start := 0
	for _, index := range indexes {
		part := strings.TrimSpace(text[start:index[1]])
		if part != "" {
			result = append(result, part)
		}
		start = index[1]
	}
	if start < len(text) {
		part := strings.TrimSpace(text[start:])
		if part != "" {
			result = append(result, part)
		}
	}
	return result
}

func splitByRegexp(text string, splitter *regexp.Regexp) []string {
	parts := splitter.Split(text, -1)
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			result = append(result, part)
		}
	}
	return result
}
