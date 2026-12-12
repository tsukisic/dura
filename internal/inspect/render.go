package inspect

import (
	_ "embed"
	"encoding/json"
	"html/template"
	"io"
	"time"
)

//go:embed report.html
var reportHTML string

var reportTemplate = template.Must(template.New("report").Funcs(template.FuncMap{
	"timestamp": func(t time.Time) string { return t.Local().Format("15:04:05.000") },
	"json":      formatJSON,
	"duration":  func(ms *int64) int64 { return *ms },
}).Parse(reportHTML))

func formatJSON(value any) (string, error) {
	data, err := json.MarshalIndent(value, "", "  ")
	return string(data), err
}

// RenderHTML produces a self-contained local report without scripts or remote assets.
func RenderHTML(w io.Writer, report *Report) error {
	return reportTemplate.Execute(w, report)
}
