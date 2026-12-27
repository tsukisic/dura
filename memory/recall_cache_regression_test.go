package memory

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRecallCacheInvalidatesSameLengthInPlaceWriteWithRestoredMtime(t *testing.T) {
	engine, _, memRoot := testEngine(t)
	path := filepath.Join(memRoot, "summaries", "2026-12-10-codex-ctime.md")
	oldContent := "---\ntopic: Cache Stamp\nupdated_at: \"2026-12-10T10:00:00Z\"\n---\n\noldtoken alpha payload\n"
	newContent := strings.Replace(oldContent, "oldtoken", "newtoken", 1)
	if len(oldContent) != len(newContent) || oldContent == newContent {
		t.Fatal("test fixture must be an equal-length replacement")
	}
	if err := os.WriteFile(path, []byte(oldContent), 0o600); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	beforeStamp := stampFromFileInfo(info)
	first, err := engine.Recall(t.Context(), MemoryRecallInput{Query: "oldtoken", Layer: "summaries"})
	if err != nil || len(first.Hits) != 1 {
		t.Fatalf("initial recall = %+v, err=%v", first, err)
	}
	time.Sleep(10 * time.Millisecond)
	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	n, writeErr := file.WriteAt([]byte(newContent), 0)
	closeErr := file.Close()
	if err := writeErr; err != nil || closeErr != nil || n != len(newContent) {
		t.Fatalf("in-place write n=%d err=%v close=%v", n, writeErr, closeErr)
	}
	if err := os.Chtimes(path, info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
	afterInfo, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	afterStamp := stampFromFileInfo(afterInfo)
	if afterStamp.size != beforeStamp.size || afterStamp.ino != beforeStamp.ino {
		t.Fatalf("fixture changed size/inode: before=%+v after=%+v", beforeStamp, afterStamp)
	}
	if afterStamp.modNano != beforeStamp.modNano {
		t.Fatalf("fixture mtime not restored: before=%d after=%d", beforeStamp.modNano, afterStamp.modNano)
	}
	if afterStamp.hasCtime && afterStamp.ctimeNano == beforeStamp.ctimeNano {
		t.Fatal("ctime did not change after in-place write")
	}
	second, err := engine.Recall(t.Context(), MemoryRecallInput{Query: "newtoken", Layer: "summaries"})
	if err != nil || len(second.Hits) != 1 || !strings.Contains(second.Hits[0].Content, "newtoken") {
		t.Fatalf("recall after same-length in-place write = %+v, err=%v", second, err)
	}
	old, err := engine.Recall(t.Context(), MemoryRecallInput{Query: "oldtoken", Layer: "summaries"})
	if err != nil || len(old.Hits) != 0 {
		t.Fatalf("stale cache returned old content after overwrite: %+v, err=%v", old, err)
	}
}

func TestRecallCacheSharedTotalBudgetAndApproxSizeAccounting(t *testing.T) {
	doc := &cachedRecallDoc{
		title: "Title", lowerTitle: "title", body: "body", lowerBody: "body",
		sessionID: "session", agent: "codex", updatedAt: "2026-12-10T10:00:00Z",
		memIDs: []string{"m_1", "m_2"},
	}
	docSize := recallDocApproxSize(doc)
	if docSize < bigramBitsetWords*8 {
		t.Fatalf("doc approxSize %d omits bigram bitset overhead", docSize)
	}
	doc.memIDs = append(doc.memIDs, strings.Repeat("m", 64))
	if recallDocApproxSize(doc) <= docSize {
		t.Fatal("doc approxSize ignores memIDs")
	}
	topic := &cachedTopicCard{card: MemoryTopicCard{
		Slug: "slug", Title: "A大标题", Body: "正文", Path: "core/topics/slug.md",
		ReadKey: "topics/slug.md", UpdatedAt: "2026-12-10T10:00:00Z",
		Scopes: []string{"project:a"}, Related: []string{"topic-b"},
	}, lowerTitle: "a大标题", lowerBody: "正文"}
	topicSize := recallTopicApproxSize(topic)
	if topicSize < bigramBitsetWords*8 {
		t.Fatalf("topic approxSize %d omits bigram bitset overhead", topicSize)
	}
	topic.card.Scopes = append(topic.card.Scopes, strings.Repeat("s", 64))
	if recallTopicApproxSize(topic) <= topicSize {
		t.Fatal("topic approxSize ignores Scopes")
	}
	beforeRelated := recallTopicApproxSize(topic)
	topic.card.Related = append(topic.card.Related, strings.Repeat("r", 64))
	if recallTopicApproxSize(topic) <= beforeRelated {
		t.Fatal("topic approxSize ignores Related")
	}

	cache := newRecallIndexCache()
	cache.putDoc(&cachedRecallDoc{key: "summary/a", approxSize: 40 << 20})
	cache.putTopic("topic-a", &cachedTopicCard{approxSize: 30 << 20})
	if cache.totalBytes > recallCacheMaxBytes {
		t.Fatalf("shared cache total %d exceeds cap %d", cache.totalBytes, recallCacheMaxBytes)
	}
	if _, ok := cache.docs["summary/a"]; ok {
		t.Fatal("putting a large topic did not evict the existing doc to stay within budget")
	}
	if _, ok := cache.topics["topic-a"]; !ok {
		t.Fatal("large topic was not retained after eviction")
	}
	cache.putDoc(&cachedRecallDoc{key: "summary/b", approxSize: 40 << 20})
	if cache.totalBytes > recallCacheMaxBytes {
		t.Fatalf("shared cache total %d exceeds cap %d", cache.totalBytes, recallCacheMaxBytes)
	}
	if _, ok := cache.topics["topic-a"]; ok {
		t.Fatal("putting a large doc did not evict the existing topic to stay within budget")
	}
	for i := 0; i < 25; i++ {
		cache.putDoc(&cachedRecallDoc{key: "d/" + string(rune('a'+i)), approxSize: 8 << 20})
		if cache.totalBytes > recallCacheMaxBytes {
			t.Fatalf("iteration %d total %d exceeds cap %d", i, cache.totalBytes, recallCacheMaxBytes)
		}
	}
	for i := 0; i < 25; i++ {
		cache.putTopic("t/"+string(rune('a'+i)), &cachedTopicCard{approxSize: 8 << 20})
		if cache.totalBytes > recallCacheMaxBytes {
			t.Fatalf("topic iteration %d total %d exceeds cap %d", i, cache.totalBytes, recallCacheMaxBytes)
		}
	}
}
