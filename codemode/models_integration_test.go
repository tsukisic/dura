package codemode_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"image"
	"image/png"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/gopi/codemode"
)

const positiveResponse = `{"answers":{"ok":{"type":"noul","noul":0.9}},"usage":{"input_tokens":3,"output_tokens":1}}`

func fixtureImage(t *testing.T) string {
	t.Helper()
	var imageData bytes.Buffer
	if err := png.Encode(&imageData, image.NewRGBA(image.Rect(0, 0, 1, 1))); err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(imageData.Bytes())
}

func TestConfiguredModelsThroughCLI(t *testing.T) {
	home := t.TempDir()
	t.Setenv("GOPI_HOME", home)
	t.Setenv("GOPI_TEST_MODELS_TOKEN", "fixture-token")
	t.Setenv("GOPI_TEST_MODELS_MISSING_TOKEN", "")
	picture := fixtureImage(t)
	final := make(chan string, 2)
	var classifierPosts, generationPosts, editPosts, routerPosts, llamaReadouts, decisionsPosts atomic.Int32
	const code = `
const classifier = await models.getModelOfType("classifier", "fixture", "classify");
const unavailable = await models.getModel("fixture", "offline");
const missing = await models.getModelOfType("chat", "fixture", "classify");
const listed = await models.getAvailable("fixture");
const typed = await models.getModelsOfType("classifier", "fixture");
if (listed.length !== 2 || typed.length !== 2 || unavailable.available || missing !== undefined) throw Error("catalog");
const photoModel = (await models.getAvailableOfType("image", "fixture"))[0];
const prompt = {type:"text", text:"make a test image"};
const generated = await models.generateImages(photoModel, {input:[prompt]});
if (generated.stopReason !== "stop") throw Error(generated.errorMessage);
const photo = generated.output[0];
const [edit, route, classified] = await Promise.all([
  models.generateImages(photoModel, {input:[prompt, photo]}),
  models.generateImages({provider:"openrouter", id:"painter"}, {input:[prompt, photo]}),
  models.classify({...classifier, baseUrl:"http://invalid.test"}, {
    state:{shape:"square"}, images:[photo],
    questions:{ok:{type:"bool", instructions:"Is it square?", criteria:{"true":"square","false":"other"}}}
  })
]);
if ([edit, route, classified].some(x => x.stopReason !== "stop")) throw Error(JSON.stringify([edit.errorMessage, route.errorMessage, classified.errorMessage]));
const questions = {ok:{type:"bool", instructions:"Is it square?", criteria:{"true":"square","false":"other"}}};
const [llama, decision] = await Promise.all([
  models.classify({provider:"llama.cpp", id:"fixture-chat"}, {state:{shape:"square"}, questions}),
  models.classify({provider:"openai", id:"fixture-decisions"}, {state:{shape:"square"}, images:[photo], questions}),
]);
if (llama.stopReason !== "stop" || decision.stopReason !== "stop") throw Error(JSON.stringify([llama, decision]));
if (Math.abs(llama.answers.ok.probability-0.75)>1e-9 || decision.answers.ok.probability!==0.8 ||
    decision.usage.totalTokens!==5) throw Error("classification outputs");
image(edit.output[0]);
text(route.output[0].text);
return [classified.answers.ok.probability, classified.usage.totalTokens, route.usage.cost.total];`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/fixture/systemone":
			classifierPosts.Add(1)
			var body struct {
				Model     string
				State     []any
				Questions map[string]codemode.ClassifierQuestion
				Assets    map[string]map[string]string
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Model != "classify" ||
				body.Questions["ok"].Type != "noul" || body.Assets["<image-1>"]["data_base64"] != picture ||
				len(body.State) != 2 || body.State[0] != "<image-1>" ||
				r.Header.Get("TypeSafe-Danger-Zone-Images") != "true" ||
				r.Header.Get("Authorization") != "Bearer fixture-token" {
				t.Errorf("unexpected System One request: %+v, %v", body, err)
			}
			fmt.Fprint(w, positiveResponse)
		case "/fixture/images/generations":
			generationPosts.Add(1)
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body["model"] != "gpt-image-fixture" || body["prompt"] != "make a test image" {
				t.Errorf("generation request: %+v, %v", body, err)
			}
			fmt.Fprintf(w, `{"data":[{"b64_json":%q}]}`, picture)
		case "/fixture/images/edits":
			editPosts.Add(1)
			if err := r.ParseMultipartForm(1 << 20); err != nil || r.FormValue("model") != "gpt-image-fixture" ||
				r.FormValue("prompt") != "make a test image" || len(r.MultipartForm.File["image[]"]) != 1 {
				t.Errorf("unexpected multipart edit: %v", err)
			}
			fmt.Fprintf(w, `{"data":[{"b64_json":%q}]}`, picture)
		case "/fixture/chat/completions":
			routerPosts.Add(1)
			var body struct {
				Model      string
				Modalities []string
				Messages   []struct{ Content []map[string]any }
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Model != "painter" ||
				strings.Join(body.Modalities, ",") != "image,text" || len(body.Messages) != 1 ||
				len(body.Messages[0].Content) != 2 || body.Messages[0].Content[1]["type"] != "image_url" {
				t.Errorf("image chat request: %+v, %v", body, err)
			}
			fmt.Fprintf(w, `{"choices":[{"message":{"content":"router image","images":[{"image_url":{"url":%q}}]}}],"usage":{"cost":0.125}}`, "data:image/png;base64,"+picture)
		case "/fixture-llama/tokenize":
			var body struct {
				Model   string
				Content string
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Model != "fixture-chat" {
				t.Errorf("tokenization request: %+v, %v", body, err)
			}
			switch body.Content {
			case "\n":
				fmt.Fprint(w, `{"tokens":[1]}`)
			case "\nYes":
				fmt.Fprint(w, `{"tokens":[1,{"id":7}]}`)
			case "\nNo":
				fmt.Fprint(w, `{"tokens":[1,8]}`)
			default:
				t.Errorf("unexpected content for tokenization: %q", body.Content)
				http.Error(w, "bad request", http.StatusBadRequest)
			}
		case "/fixture-llama/apply-template":
			var body struct {
				Model    string
				Messages []struct{ Role, Content string }
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Model != "fixture-chat" ||
				len(body.Messages) != 2 || !strings.Contains(body.Messages[1].Content, "Yes means: square") ||
				strings.Count(body.Messages[1].Content, "State:") != 2 {
				t.Errorf("template request: %+v, %v", body, err)
			}
			fmt.Fprint(w, `{"prompt":"fixture<think>"}`)
		case "/fixture-llama/completion":
			ordinal := llamaReadouts.Add(1)
			var body struct {
				Model    string
				Prompt   string
				NProbs   int  `json:"n_probs"`
				NPredict int  `json:"n_predict"`
				Post     bool `json:"post_sampling_probs"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Model != "fixture-chat" ||
				body.Prompt != "fixture<think></think>" || body.NPredict != 1 || body.Post ||
				ordinal == 1 && body.NProbs != 256 || ordinal == 2 && body.NProbs != 4096 {
				t.Errorf("next-token request: %+v, %v", body, err)
			}
			if ordinal == 1 {
				fmt.Fprint(w, `{"completion_probabilities":[{"top_logprobs":[{"id":7,"logprob":-1}]}]}`)
			} else {
				fmt.Fprint(w, `{"completion_probabilities":[{"top_logprobs":[{"id":7,"logprob":-1},{"id":8,"logprob":-2.0986122886681098}]}]}`)
			}
		case "/fixture/decisions":
			decisionsPosts.Add(1)
			var body struct {
				Model     string
				Input     []struct{ Content []map[string]string }
				Questions []struct{ Type, Name, Instructions string }
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Model != "fixture-decisions" ||
				len(body.Input) != 1 || len(body.Input[0].Content) != 2 ||
				body.Input[0].Content[1]["image_url"] != "data:image/png;base64,"+picture ||
				len(body.Questions) != 1 || body.Questions[0].Type != "predicate" ||
				!strings.Contains(body.Questions[0].Instructions, "True means: square") {
				t.Errorf("Decisions request: %+v, %v", body, err)
			}
			fmt.Fprint(w, `{"answers":[{"name":"ok","type":"predicate","probability":0.8}],"usage":{"input_tokens":4,"output_tokens":1}}`)
		case "/chat/completions":
			var req struct {
				Messages []struct {
					Role    string
					Content json.RawMessage
				}
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("chat request: %v", err)
				http.Error(w, "bad chat request", http.StatusBadRequest)
				return
			}
			var result string
			imageSeen := false
			for _, message := range req.Messages {
				switch message.Role {
				case "tool":
					_ = json.Unmarshal(message.Content, &result)
				case "user":
					imageSeen = imageSeen || bytes.Contains(message.Content, []byte(picture))
				}
			}
			w.Header().Set("Content-Type", "text/event-stream")
			if result != "" {
				if !imageSeen {
					t.Error("generated image did not reach the configured chat model")
				}
				final <- result
				writeChatFixture(w, "stop", map[string]any{"content": "done"})
				return
			}
			args, _ := json.Marshal(map[string]string{"code": code})
			writeChatFixture(w, "tool_calls", map[string]any{"tool_calls": []any{map[string]any{
				"index": 0, "id": "model-suite", "function": map[string]string{"name": "codemode", "arguments": string(args)},
			}}})
		default:
			t.Errorf("unconfigured endpoint called: %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	endpoint := server.URL + "/fixture"
	settings := fmt.Sprintf(`{"codemodeModels":[
		{"type":"classifier","id":"classify","provider":"fixture","api":"typesafe-system-one","baseUrl":%q,"input":["text","image"],"apiKeyEnv":"GOPI_TEST_MODELS_TOKEN"},
		{"type":"classifier","id":"offline","provider":"fixture","api":"typesafe-system-one","baseUrl":%q,"apiKeyEnv":"GOPI_TEST_MODELS_MISSING_TOKEN"},
		{"type":"image","id":"gpt-image-fixture","provider":"fixture","api":"openai-images","baseUrl":%q,"input":["text","image"]},
		{"type":"image","id":"painter","provider":"openrouter","api":"openrouter-images","baseUrl":%q,"input":["text","image"],"outputText":true},
		{"type":"classifier","id":"fixture-chat","provider":"llama.cpp","api":"llama-cpp-classify","baseUrl":%q},
		{"type":"classifier","id":"fixture-decisions","provider":"openai","api":"openai-decisions","baseUrl":%q,"input":["text","image"]}
	]}`, endpoint, endpoint, endpoint, endpoint, server.URL+"/fixture-llama/v1", endpoint)
	if err := os.WriteFile(filepath.Join(home, "settings.json"), []byte(settings), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	rpc := startCLI(t, ctx, server.URL, "durable", filepath.Join(t.TempDir(), "models.sqlite"))
	rpc.command(t, "prompt", "check all models", true)
	rpc.close(t)
	select {
	case result := <-final:
		if !strings.Contains(result, "router image") || !strings.Contains(result, "[0.9,4,0.125]") {
			t.Fatalf("unexpected model result %s", result)
		}
	default:
		t.Fatal("no tool result reached the chat endpoint")
	}
	if llamaReadouts.Load() != 2 || decisionsPosts.Load() != 1 {
		t.Fatalf("unexpected llama.cpp readouts %d or Decisions posts %d", llamaReadouts.Load(), decisionsPosts.Load())
	}
	if classifierPosts.Load() != 1 || generationPosts.Load() != 1 || editPosts.Load() != 1 || routerPosts.Load() != 1 {
		t.Fatalf("unexpected endpoint call counts %d/%d/%d/%d", classifierPosts.Load(), generationPosts.Load(), editPosts.Load(), routerPosts.Load())
	}
}

func writeChatFixture(w http.ResponseWriter, reason string, delta map[string]any) {
	data, _ := json.Marshal(map[string]any{"choices": []any{map[string]any{"delta": delta, "finish_reason": reason}}})
	fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", data)
}

func TestModelHTTPParallelismBudgetAndError(t *testing.T) {
	var requests, active, peak atomic.Int32
	gate := make(chan struct{})
	var opened sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		current := active.Add(1)
		defer active.Add(-1)
		for previous := peak.Load(); current > previous && !peak.CompareAndSwap(previous, current); previous = peak.Load() {
		}
		ordinal := requests.Add(1)
		if current == 4 {
			opened.Do(func() { close(gate) })
		}
		select {
		case <-gate:
		case <-r.Context().Done():
			return
		}
		if ordinal == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		fmt.Fprint(w, positiveResponse)
	}))
	defer server.Close()
	models, err := codemode.NewHTTPModels([]codemode.HTTPModel{{
		ModelInfo: codemode.ModelInfo{ModelRef: codemode.ModelRef{Provider: "fixture", ID: "classify"}, Type: codemode.ModelClassifier, API: codemode.SystemOneAPI},
		BaseURL:   server.URL,
	}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	tool, err := codemode.NewWithModels(nil, codemode.NewMemoryStore(), models)
	if err != nil {
		t.Fatal(err)
	}
	const code = `
const calls = Array.from({length:17}, () => models.classify({provider:"fixture", id:"classify"},
 {state:{}, questions:{ok:{type:"bool",instructions:"Check",criteria:{"true":"yes","false":"no"}}}}));
const results = await Promise.all(calls);
return [results.filter(r=>r.stopReason==="stop").length, results.filter(r=>r.errorMessage?.includes("429")).length,
 results.filter(r=>r.errorMessage?.includes("limit")).length];`
	output, err := runScript(t, tool, code, 5000)
	if err != nil || !strings.Contains(output, "[15,1,1]") || peak.Load() != 4 || requests.Load() != 16 {
		t.Fatalf("result %q, error %v, requests %d, peak %d", output, err, requests.Load(), peak.Load())
	}
}
