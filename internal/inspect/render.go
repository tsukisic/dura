package inspect

import (
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"html/template"
	"io"
	"time"
)

//go:embed report.html
var reportHTML string

var reportTemplate = template.Must(template.New("report").Funcs(template.FuncMap{
	"timestamp":     func(t time.Time) string { return t.Local().Format("15:04:05.000") },
	"json":          formatJSON,
	"duration":      func(ms *int64) int64 { return *ms },
	"gatewayLink":   gatewayAnchor,
	"gatewayAnchor": gatewayAnchor,
}).Parse(reportHTML))

func gatewayAnchor(traceID, requestID string) string {
	encoding := base64.RawURLEncoding
	return "request-" + encoding.EncodeToString([]byte(traceID)) + "." + encoding.EncodeToString([]byte(requestID))
}

func formatJSON(value any) (string, error) {
	data, err := json.MarshalIndent(value, "", "  ")
	return string(data), err
}

// RenderHTML produces a self-contained local report without scripts or remote assets.
func RenderHTML(w io.Writer, report *Report) error {
	links := make(map[string]bool)
	for _, gateway := range report.Gateway {
		for _, request := range gateway.Requests {
			links[gatewayAnchor(gateway.TraceID, request.ID)] = true
		}
	}
	renderer, err := reportTemplate.Clone()
	if err != nil {
		return err
	}
	renderer.Funcs(template.FuncMap{"gatewayLink": func(traceID, requestID string) string {
		if anchor := gatewayAnchor(traceID, requestID); links[anchor] {
			return anchor
		}
		return ""
	}})
	return renderer.Execute(w, report)
}
