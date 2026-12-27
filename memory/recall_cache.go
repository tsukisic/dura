package memory

import (
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
)

const (
	recallCacheMaxBytes = 64 << 20 // 64 MiB hard cap for huge accounts
	bigramBitsetWords   = 64       // 4096 bits (512 bytes) per cached document
	bigramBitsetMask    = bigramBitsetWords*64 - 1
)

type bigramBitset [bigramBitsetWords]uint64

func bigramHash(r0, r1 rune) uint32 {
	h := uint32(r0)*2654435761 ^ uint32(r1)*2246822519
	h ^= h >> 16
	return h & bigramBitsetMask
}

func (b *bigramBitset) addText(s string) {
	var prev rune
	hasPrev := false
	for _, r := range s {
		if hasPrev {
			idx := bigramHash(prev, r)
			b[idx>>6] |= 1 << (idx & 63)
		}
		prev = r
		hasPrev = true
	}
}

func (b *bigramBitset) hasAll(indices []uint16) bool {
	for _, idx := range indices {
		if b[idx>>6]&(uint64(1)<<(idx&63)) == 0 {
			return false
		}
	}
	return true
}

func compileBigramIndices(s string) []uint16 {
	var out []uint16
	var prev rune
	hasPrev := false
	for _, r := range s {
		if hasPrev {
			out = append(out, uint16(bigramHash(prev, r)))
		}
		prev = r
		hasPrev = true
	}
	return out
}

type fileStamp struct {
	size    int64
	modNano int64
	ino     uint64
}

func stampFromFileInfo(info os.FileInfo) fileStamp {
	st := fileStamp{
		size:    info.Size(),
		modNano: info.ModTime().UnixNano(),
	}
	if stat, ok := info.Sys().(*syscall.Stat_t); ok && stat != nil {
		st.ino = stat.Ino
	}
	return st
}

type cachedRecallDoc struct {
	stamp         fileStamp
	dir           string
	name          string
	key           string
	title         string
	body          string
	lowerTitle    string
	lowerBody     string
	sessionID     string
	agent         string
	updatedAt     string
	updatedAtTime int64 // UnixNano (0 if zero)
	filenameDate  int64 // UnixNano of YYYY-MM-DD prefix (0 if invalid)
	memIDs        []string
	bigrams       bigramBitset
	approxSize    int64
}

type cachedTopicCard struct {
	stamp      fileStamp
	card       MemoryTopicCard
	lowerTitle string
	lowerBody  string
	bigrams    bigramBitset
	approxSize int64
}

type recallIndexCache struct {
	mu          sync.RWMutex
	docs        map[string]*cachedRecallDoc
	docsBytes   int64
	topics      map[string]*cachedTopicCard
	topicsBytes int64
}

func newRecallIndexCache() *recallIndexCache {
	return &recallIndexCache{
		docs:   make(map[string]*cachedRecallDoc),
		topics: make(map[string]*cachedTopicCard),
	}
}

func (c *recallIndexCache) getDoc(key string, stamp fileStamp) (*cachedRecallDoc, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.RLock()
	doc, ok := c.docs[key]
	c.mu.RUnlock()
	if !ok || doc.stamp != stamp {
		return nil, false
	}
	return doc, true
}

func (c *recallIndexCache) putDoc(doc *cachedRecallDoc) {
	if c == nil || doc == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if prev, ok := c.docs[doc.key]; ok {
		c.docsBytes -= prev.approxSize
		delete(c.docs, doc.key)
	}
	if doc.approxSize > recallCacheMaxBytes {
		return
	}
	if c.docsBytes+doc.approxSize > recallCacheMaxBytes {
		for k, v := range c.docs {
			delete(c.docs, k)
			c.docsBytes -= v.approxSize
			if c.docsBytes+doc.approxSize <= recallCacheMaxBytes {
				break
			}
		}
	}
	c.docs[doc.key] = doc
	c.docsBytes += doc.approxSize
}

func (c *recallIndexCache) pruneDir(dir string, live map[string]struct{}) {
	if c == nil {
		return
	}
	prefix := dir + "/"
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, v := range c.docs {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		if _, ok := live[k]; !ok {
			c.docsBytes -= v.approxSize
			delete(c.docs, k)
		}
	}
}

func (c *recallIndexCache) getTopic(name string, stamp fileStamp) (*cachedTopicCard, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.RLock()
	entry, ok := c.topics[name]
	c.mu.RUnlock()
	if !ok || entry.stamp != stamp {
		return nil, false
	}
	return entry, true
}

func (c *recallIndexCache) putTopic(name string, entry *cachedTopicCard) {
	if c == nil || entry == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if prev, ok := c.topics[name]; ok {
		c.topicsBytes -= prev.approxSize
		delete(c.topics, name)
	}
	if entry.approxSize > recallCacheMaxBytes {
		return
	}
	if c.topicsBytes+entry.approxSize > recallCacheMaxBytes {
		for k, v := range c.topics {
			delete(c.topics, k)
			c.topicsBytes -= v.approxSize
			if c.topicsBytes+entry.approxSize <= recallCacheMaxBytes {
				break
			}
		}
	}
	c.topics[name] = entry
	c.topicsBytes += entry.approxSize
}

func (c *recallIndexCache) pruneTopics(live map[string]struct{}) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, v := range c.topics {
		if _, ok := live[k]; !ok {
			c.topicsBytes -= v.approxSize
			delete(c.topics, k)
		}
	}
}

func cloneTopicCard(card MemoryTopicCard) MemoryTopicCard {
	card.Scopes = slices.Clone(card.Scopes)
	card.Related = slices.Clone(card.Related)
	return card
}
