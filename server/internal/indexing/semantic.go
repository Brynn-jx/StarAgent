package indexing

import (
	"strings"
	"unicode"
)

func semanticSplit(text string, minChars, maxChars int, threshold float64) []string {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil
	}
	if runeLen(text) <= minChars {
		return []string{text}
	}
	sentences := splitSentences(text)
	if len(sentences) <= 1 {
		return []string{text}
	}

	result := make([]string, 0, len(sentences))
	var current strings.Builder
	currentTokens := map[string]struct{}{}
	flush := func() {
		piece := strings.TrimSpace(current.String())
		if piece != "" {
			result = append(result, piece)
		}
		current.Reset()
		currentTokens = map[string]struct{}{}
	}

	for _, sentence := range sentences {
		sentenceTokens := extractTokens(sentence)
		exceedMax := current.Len() > 0 && runeLen(current.String())+runeLen(sentence) > maxChars
		similarity := 1.0
		if len(currentTokens) > 0 {
			similarity = jaccard(currentTokens, sentenceTokens)
		}
		semanticBreak := current.Len() > 0 && runeLen(current.String()) >= minChars && similarity < threshold
		if exceedMax || semanticBreak {
			flush()
		}
		current.WriteString(sentence)
		for token := range sentenceTokens {
			currentTokens[token] = struct{}{}
		}
	}
	flush()
	if len(result) == 0 {
		return []string{text}
	}
	return result
}

func extractTokens(text string) map[string]struct{} {
	tokens := make(map[string]struct{})
	var word strings.Builder
	flushWord := func() {
		if word.Len() == 0 {
			return
		}
		tokens[strings.ToLower(word.String())] = struct{}{}
		word.Reset()
	}

	runes := []rune(text)
	chinese := make([]rune, 0, len(runes))
	for _, current := range runes {
		if unicode.Is(unicode.Han, current) {
			flushWord()
			chinese = append(chinese, current)
			continue
		}
		if len(chinese) > 0 {
			addChineseTokens(tokens, chinese)
			chinese = chinese[:0]
		}
		if unicode.IsLetter(current) || unicode.IsDigit(current) {
			word.WriteRune(current)
			continue
		}
		flushWord()
	}
	flushWord()
	if len(chinese) > 0 {
		addChineseTokens(tokens, chinese)
	}
	return tokens
}

func addChineseTokens(tokens map[string]struct{}, chars []rune) {
	if len(chars) == 1 {
		tokens[string(chars[0])] = struct{}{}
		return
	}
	for i := 0; i < len(chars)-1; i++ {
		tokens[string(chars[i:i+2])] = struct{}{}
	}
}

func jaccard(left, right map[string]struct{}) float64 {
	if len(left) == 0 || len(right) == 0 {
		return 0
	}
	intersection := 0
	for token := range left {
		if _, ok := right[token]; ok {
			intersection++
		}
	}
	union := len(left) + len(right) - intersection
	if union == 0 {
		return 0
	}
	return float64(intersection) / float64(union)
}
