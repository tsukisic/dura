package pisession_test

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/pisession"
	"github.com/tsukisic/gopi/session"
)

func TestPiUsageAttributionAndNativeRoundTrip(t *testing.T) {
	text := strings.Replace(transcript, `"model":"fixture"`, `"model":"fixture","responseModel":"actual"`, 1)
	text = strings.Replace(text, `"usage":{"input":13,"output":7}`,
		`"usage":{"input":13,"output":7,"cacheRead":4,"cost":{"total":0.25}}`, 1)
	text = strings.Replace(text, `"tokensBefore":80`, `"tokensBefore":80,"usage":{"input":10,"output":2,"cost":{"total":0}}`, 1)
	archive, err := pisession.Decode(strings.NewReader(text))
	if err != nil {
		t.Fatal(err)
	}
	model := archive.Entries[1].ModelUsage
	if len(model) != 1 || model[0].Model != "actual" || model[0].Provider != "openai" || model[0].Tokens.CacheRead != 4 ||
		model[0].CostUSD == nil || *model[0].CostUSD != 0.25 {
		t.Fatalf("model accounting = %+v", model)
	}
	compact := archive.Entries[5].ModelUsage
	if len(compact) != 1 || compact[0].CostUSD != nil || compact[0].Tokens.TotalTokens() != 12 {
		t.Fatalf("legacy summary accounting = %+v", compact)
	}
	free := 0.0
	archive.Entries[5].ModelUsage = []agent.ModelUsage{
		{Provider: "g", Model: "summary-a", Tokens: agent.Usage{Input: 7, Output: 2}, CostUSD: &free},
		{Provider: "g", Model: "summary-b", Tokens: agent.Usage{Input: 3}},
	}
	archive.Entries[0].Model = "gateway/auto"
	archive.Entries[1].Model = ""
	archive.Records = nil // Export the projected GoPi records without Pi's raw layouts.
	var encoded bytes.Buffer
	if err := pisession.Encode(&encoded, archive); err != nil {
		t.Fatal(err)
	}
	reopened, err := pisession.Decode(&encoded)
	if err != nil {
		t.Fatal(err)
	}
	for _, i := range []int{1, 5} {
		if !reflect.DeepEqual(reopened.Entries[i].ModelUsage, archive.Entries[i].ModelUsage) {
			t.Fatalf("record %d lost accounting: %+v", i, reopened.Entries[i].ModelUsage)
		}
	}
	if selected := session.BranchModel(reopened.Entries, "left"); selected != "gateway/auto" {
		t.Fatalf("branch model = %q, want original selection gateway/auto", selected)
	}
}
