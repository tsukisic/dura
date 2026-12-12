package inspect

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tsukisic/dura/trace"
)

func TestCapGateReportLinksExactRequest(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/admin/traces/missing" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.URL.EscapedPath() != "/admin/traces/a%2Fb" || r.URL.Query().Get("project_id") != "project & test" ||
			r.Header.Get("Authorization") != "Bearer private-admin-token" {
			t.Errorf("unexpected CapGate request %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		fmt.Fprint(w, `{"trace_id":"a/b","project_id":"project & test","requests":[{"id":"req-1","kind":"chat","status":"completed","observation":{"turn":{"text":"<script>alert(1)</script>"}}}]}`)
	}))
	defer server.Close()
	report := &Report{TraceIDs: []string{"a/b", "missing"}, Conversations: []*Conversation{{
		ID: "root", Events: []trace.Event{
			{TraceID: "a/b", Kind: "gateway_response", GatewayRequestID: "req-1"},
			{TraceID: "missing", Kind: "gateway_response", GatewayRequestID: "req-1"},
		},
	}}}
	if err := EnrichGateway(t.Context(), report, server.URL, "project & test", "private-admin-token"); err != nil {
		t.Fatal(err)
	}
	if len(report.Gateway) != 2 || report.Gateway[0].Error != "" || !strings.Contains(report.Gateway[1].Error, "404") {
		t.Fatalf("unexpected gateway results: %+v", report.Gateway)
	}
	var html bytes.Buffer
	if err := RenderHTML(&html, report); err != nil {
		t.Fatal(err)
	}
	page := html.String()
	anchor := gatewayAnchor("a/b", "req-1")
	if !strings.Contains(page, `href="#`+anchor+`"`) || !strings.Contains(page, `id="`+anchor+`"`) ||
		strings.Contains(page, `href="#`+gatewayAnchor("missing", "req-1")+`"`) {
		t.Fatal("gateway request anchor did not match its trace")
	}
	if strings.Contains(page, "<script>") || strings.Contains(page, "private-admin-token") {
		t.Fatal("report contains an unescaped payload or the admin token")
	}
}
