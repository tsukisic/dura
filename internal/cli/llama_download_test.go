package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/gopi/sdk"
)

func TestLlamaDownloadWorkflow(t *testing.T) {
	const repo, model = "owner/test-gguf", "owner/test-gguf:Q4_K_M"
	for _, cancelDownload := range []bool{false, true} {
		name := "complete"
		if cancelDownload {
			name = "cancel"
		}
		t.Run(name, func(t *testing.T) {
			ctx, stop := context.WithTimeout(context.Background(), 7*time.Second)
			defer stop()
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			var downloading, unloaded, reloaded, finished atomic.Bool
			router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer llama-test-key" {
					t.Error("router request did not use its own key")
				}
				switch {
				case r.Method == http.MethodGet && r.URL.Path == "/models/sse":
					http.NotFound(w, r)
				case r.Method == http.MethodGet && r.URL.Path == "/models":
					if r.URL.Query().Get("reload") == "1" {
						reloaded.Store(true)
					}
					switch {
					case finished.Load():
						fmt.Fprintf(w, `{"data":[{"id":%q,"status":{"value":"unloaded"}}]}`, model)
					case downloading.Load():
						fmt.Fprintf(w, `{"data":[{"id":%q,"status":{"value":"downloading","progress":{"first":{"done":1024,"total":2048},"second":{"done":1024,"total":6144}}}}]}`, model)
					default:
						fmt.Fprint(w, `{"data":[]}`)
					}
				case r.Method == http.MethodPost:
					var body struct{ Model string }
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Model != model {
						t.Errorf("unexpected model request for %q: %v", body.Model, err)
					}
					switch r.URL.Path {
					case "/models":
						downloading.Store(true)
					case "/models/unload":
						unloaded.Store(true)
					default:
						t.Errorf("unexpected router request %s", r.URL.Path)
					}
				default:
					t.Errorf("unexpected router request %s %s", r.Method, r.URL.Path)
				}
			}))
			defer router.Close()
			hf := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "" {
					t.Error("public mirror received credentials")
				}
				query := r.URL.Query()
				switch r.URL.Path {
				case "/api/models":
					if query.Get("search") != "example model" || query.Get("filter") != "gguf" || query.Get("sort") != "downloads" {
						t.Errorf("unexpected search filters %v", query)
					}
					fmt.Fprintf(w, `[{"id":%q,"downloads":42}]`, repo)
				case "/api/models/" + repo:
					if query.Get("blobs") != "true" {
						t.Error("file sizes were not requested")
					}
					fmt.Fprint(w, `{"gated":"manual","siblings":[
						{"rfilename":"weights/test-Q4_K_M-00001-of-00002.gguf","size":2048},
						{"rfilename":"weights/test-Q4_K_M-00002-of-00002.gguf","size":4096},
						{"rfilename":"test-Q8_0.gguf","size":2048},
						{"rfilename":"mmproj-test-F16.gguf","size":4096},
						{"rfilename":"test-BF16.gguf"}
					]}`)
				default:
					t.Errorf("unexpected HF path %s", r.URL.Path)
				}
			}))
			defer hf.Close()
			t.Setenv("LLAMA_BASE_URL", router.URL+"/v1")
			t.Setenv("LLAMA_API_KEY", "llama-test-key")
			t.Setenv("HF_ENDPOINT", hf.URL)
			t.Setenv("HF_TOKEN", "hf-test-key")
			ui := sdk.NewUI()
			defer ui.Close()
			requests := ui.Requests()
			commands := commandSet{interactive: true, ui: ui, routes: &modelRoutes{home: t.TempDir()}}
			type result struct {
				message string
				err     error
			}
			resultCh := make(chan result, 1)
			go func() {
				message, err := commands.llamaCommand(ctx, "")
				resultCh <- result{message, err}
			}()
			readRequest := func(method sdk.UIMethod, title string) *sdk.UICall {
				t.Helper()
				select {
				case req := <-requests:
					if req.Request.Method != method || req.Request.Title != title {
						t.Fatalf("unexpected request method %q, title %q", req.Request.Method, req.Request.Title)
					}
					return req
				case result := <-resultCh:
					t.Fatalf("command stopped before %s with %q, %v", method, result.message, result.err)
				case <-ctx.Done():
					t.Fatalf("timed out waiting for %s", method)
				}
				return nil
			}
			respond := func(req *sdk.UICall, value string) {
				t.Helper()
				if !req.Respond(sdk.UIResponse{Value: &value}) {
					t.Fatalf("could not respond to %s with %q", req.Request.Method, value)
				}
			}
			respond(readRequest(sdk.UISelect, "llama.cpp router"), "Download a model")
			respond(readRequest(sdk.UIInput, "Search Hugging Face GGUF models"), "example model")
			respond(readRequest(sdk.UISelect, "Hugging Face GGUF models"), repo+"  (42 downloads)")
			respond(readRequest(sdk.UISelect, "Hugging Face access required"), "Continue")
			quant := readRequest(sdk.UISelect, "Select quantization")
			want := "Q4_K_M  6.00 KiB  (recommended)|Q8_0  2.00 KiB|BF16"
			if got := strings.Join(quant.Request.Options, "|"); got != want {
				t.Fatalf("quantizations %q, want %q", got, want)
			}
			respond(quant, quant.Request.Options[0])
			readRequest(sdk.UIWidget, "")
			progress := readRequest(sdk.UIWidget, "")
			if !strings.Contains(strings.Join(progress.Request.WidgetLines, "\n"), "25%  2.00 KiB / 8.00 KiB") {
				t.Fatal("incorrect aggregate download progress")
			}
			want = "Downloaded " + model
			if cancelDownload {
				cancel()
				want = "Download cancelled for " + model
			} else {
				finished.Store(true)
			}
			select {
			case result := <-resultCh:
				if result.err != nil || result.message != want {
					t.Fatalf("command result %q, %v", result.message, result.err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("command did not finish")
			}
			if unloaded.Load() != cancelDownload || reloaded.Load() == cancelDownload {
				t.Errorf("router unload %t, reload %t", unloaded.Load(), reloaded.Load())
			}
		})
	}
}

func TestLlamaDownloadSSEFailure(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	const id = "owner/example:Q8_0"
	posted := make(chan struct{})
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/models/sse":
			w.Header().Set("Content-Type", "text/event-stream")
			w.(http.Flusher).Flush()
			<-posted
			fmt.Fprintf(w, "data: {\"model\":%q,\"event\":\"download_failed\"}\r\n\r\n", id)
		case r.Method == http.MethodPost:
			close(posted)
		default:
			fmt.Fprint(w, `{"data":[]}`)
		}
	}))
	defer router.Close()
	r := llamaRouter{baseURL: router.URL}
	if _, err := r.download(ctx, id, func(string) {}); err == nil || !strings.Contains(err.Error(), "could not download") {
		t.Fatalf("expected SSE download failure, got %v", err)
	}
}
