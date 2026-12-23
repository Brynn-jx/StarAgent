package indexing

import "strings"

func buildStructureParents(blocks []Block, opt Options) []Chunk {
	seeds := make([]Chunk, 0, len(blocks))
	group := make([]Block, 0)
	section := ""
	flush := func() {
		if len(group) == 0 {
			return
		}
		seeds = append(seeds, packParentGroup(group, opt.ParentMaxChars)...)
		group = group[:0]
	}
	for _, block := range blocks {
		key := strings.TrimSpace(block.SectionPath)
		if len(group) > 0 && key != section {
			flush()
		}
		if len(group) == 0 {
			section = key
		}
		group = append(group, block)
	}
	flush()
	if len(seeds) == 0 {
		return buildWindowParents(blocks, opt.ParentMaxChars)
	}
	return seeds
}

func packParentGroup(blocks []Block, maxChars int) []Chunk {
	text := joinBlockTexts(blocks)
	if runeLen(text) <= maxChars {
		return []Chunk{parentFromBlocks(blocks, text)}
	}
	return buildWindowParents(blocks, maxChars)
}

func buildWindowParents(blocks []Block, maxChars int) []Chunk {
	seeds := make([]Chunk, 0, len(blocks))
	current := make([]Block, 0)
	currentChars := 0
	flush := func() {
		if len(current) == 0 {
			return
		}
		seeds = append(seeds, parentFromBlocks(current, joinBlockTexts(current)))
		current = current[:0]
		currentChars = 0
	}
	for _, block := range blocks {
		text := renderBlock(block)
		if text == "" {
			continue
		}
		if runeLen(text) > maxChars {
			flush()
			for _, piece := range recursiveSplit(text, maxChars, 0) {
				seeds = append(seeds, Chunk{
					Text:           piece,
					SectionPath:    block.SectionPath,
					CanonicalPath:  block.CanonicalPath,
					SourceBlockIDs: []int64{block.ID},
					PageRange:      block.PageRange,
				})
			}
			continue
		}
		extra := runeLen(text)
		if len(current) > 0 {
			extra += 2
		}
		if len(current) > 0 && currentChars+extra > maxChars {
			flush()
		}
		current = append(current, block)
		if currentChars > 0 {
			currentChars += 2
		}
		currentChars += runeLen(text)
	}
	flush()
	return seeds
}

func parentFromBlocks(blocks []Block, text string) Chunk {
	return Chunk{
		Text:           strings.TrimSpace(text),
		SectionPath:    commonSectionPath(blocks),
		CanonicalPath:  commonCanonicalPath(blocks),
		SourceBlockIDs: blockIDs(blocks),
		PageRange:      firstPageRange(blocks),
	}
}

func childSeeds(parent Chunk, blocks []Block) []Chunk {
	blockByID := make(map[int64]Block, len(blocks))
	for _, block := range blocks {
		blockByID[block.ID] = block
	}
	contained := make([]Chunk, 0, len(parent.SourceBlockIDs))
	covered := 0
	for _, id := range parent.SourceBlockIDs {
		block, ok := blockByID[id]
		if !ok {
			continue
		}
		text := renderBlock(block)
		if text == "" || !strings.Contains(parent.Text, text) {
			continue
		}
		contained = append(contained, Chunk{
			Text:           text,
			SectionPath:    firstNonEmpty(block.SectionPath, parent.SectionPath),
			CanonicalPath:  firstNonEmpty(block.CanonicalPath, parent.CanonicalPath),
			SourceBlockIDs: []int64{block.ID},
			PageRange:      firstNonEmpty(block.PageRange, parent.PageRange),
		})
		covered += runeLen(text)
	}
	if len(contained) == 0 || covered*2 < runeLen(parent.Text) {
		return []Chunk{cloneChunk(parent, parent.Text)}
	}
	return contained
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}
