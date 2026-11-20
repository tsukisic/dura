package tui

import (
	"container/list"
	"sync"
)

const (
	markdownCacheBytes = 1 << 20
	markdownCacheCount = 128
)

type markdownCacheKey struct {
	source string
	cwd    string
	width  int
	styles [4]string
}

type markdownCacheEntry struct {
	key   markdownCacheKey
	lines []string
	bytes int
}

var markdownCache = struct {
	sync.Mutex
	recent list.List
	keys   map[markdownCacheKey]*list.Element
	bytes  int
}{keys: make(map[markdownCacheKey]*list.Element)}

func assistantMarkdown(source string, width int, colors palette, streaming bool, cwd string) []string {
	if streaming || len(source) > markdownCacheBytes {
		return renderMarkdown(source, width, colors, cwd)
	}
	key := markdownCacheKey{source: source, cwd: cwd, width: width, styles: [4]string{
		colors.text.Render("x"),
		colors.heading.Render("x"),
		colors.link.Render("x"),
		colors.muted.Render("x"),
	}}

	markdownCache.Lock()
	element := markdownCache.keys[key]
	if element != nil {
		markdownCache.recent.MoveToFront(element)
		lines := element.Value.(markdownCacheEntry).lines
		markdownCache.Unlock()
		return lines
	}
	markdownCache.Unlock()

	lines := renderMarkdown(source, width, colors, cwd)
	size := len(source) + len(cwd)
	for _, line := range lines {
		size += len(line) + 16 // Each line also retains a string header.
	}
	if size > markdownCacheBytes {
		return lines
	}

	markdownCache.Lock()
	defer markdownCache.Unlock()
	if markdownCache.keys[key] != nil {
		return lines
	}
	for markdownCache.bytes+size > markdownCacheBytes || len(markdownCache.keys) >= markdownCacheCount {
		oldest := markdownCache.recent.Back()
		entry := oldest.Value.(markdownCacheEntry)
		delete(markdownCache.keys, entry.key)
		markdownCache.recent.Remove(oldest)
		markdownCache.bytes -= entry.bytes
	}
	markdownCache.keys[key] = markdownCache.recent.PushFront(markdownCacheEntry{key, lines, size})
	markdownCache.bytes += size
	return lines
}
