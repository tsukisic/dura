package memoryhost

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/memory"
	"github.com/tsukisic/dura/sdk"
)

func BenchmarkScanDuraSessionsUnchanged(b *testing.B) {
	root := b.TempDir()
	eng, err := memory.Open(memory.Config{DataDir: root, MemoryDir: filepath.Join(root, "memory")})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = eng.Close() })

	sessRoot := filepath.Join(root, "dura-sessions")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(sessRoot, 0o700); err != nil {
		b.Fatal(err)
	}
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	payload := strings.Repeat("这是一个包含工具调用与代码分析的真实会话回复内容，用来模拟中等长度的 Dura 历史会话。", 8)
	for i := 0; i < 20; i++ {
		dbPath := filepath.Join(sessRoot, fmt.Sprintf("sess-%03d.sqlite", i))
		s, err := durablesession.Open(ctx, dbPath, sdk.Config{
			Provider: duraTestProvider{reply: func(req agent.Request) agent.Reply {
				return agent.Reply{Content: []agent.Block{{Type: "text", Text: payload}}}
			}},
			Model: "mock-dura",
			CWD:   workDir,
		})
		if err != nil {
			b.Fatal(err)
		}
		for t := 0; t < 20; t++ {
			if _, err := s.PromptWithKey(ctx, fmt.Sprintf("turn-%d", t), fmt.Sprintf("请分析第 %d 轮的架构设计与性能瓶颈", t)); err != nil {
				b.Fatal(err)
			}
		}
		if err := s.Close(); err != nil {
			b.Fatal(err)
		}
	}

	roots := &memory.SessionSourceRoots{Dura: []string{sessRoot}}
	rep, err := eng.ScanSessions(ctx, memory.SessionScanOptions{Roots: roots, QuietPeriod: 0})
	if err != nil || rep.Scanned != 20 {
		b.Fatalf("initial scan failed: rep=%+v err=%v", rep, err)
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		rep, err := eng.ScanSessions(ctx, memory.SessionScanOptions{Roots: roots, QuietPeriod: 0})
		if err != nil || rep.SkippedUnchanged != 20 {
			b.Fatalf("unchanged scan failed: rep=%+v err=%v", rep, err)
		}
	}
}
