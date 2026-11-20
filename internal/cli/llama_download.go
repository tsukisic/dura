package cli

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/tsukisic/gopi/sdk"
)

type llamaFileProgress struct {
	Done, Total int64
}

type llamaDownloadEvent struct {
	Model, Event string
	Data         json.RawMessage
}

func (r llamaRouter) watchDownload(ctx context.Context, id string, events chan<- llamaDownloadEvent) {
	resp, err := r.open(ctx, http.MethodGet, "/sse", nil)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return // Polling also supports routers without SSE.
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	var data []string
	for scanner.Scan() {
		line := scanner.Text()
		if value, ok := strings.CutPrefix(line, "data:"); ok {
			data = append(data, strings.TrimPrefix(value, " "))
		}
		if line != "" || len(data) == 0 {
			continue
		}
		var event llamaDownloadEvent
		err := json.Unmarshal([]byte(strings.Join(data, "\n")), &event)
		data = data[:0]
		if err != nil || event.Model != id {
			continue
		}
		switch event.Event {
		case "download_progress", "download_finished", "download_failed":
			select {
			case events <- event:
			case <-ctx.Done():
				return
			}
		}
	}
}

func llamaBytes(size int64) string {
	if size < 1024 {
		return fmt.Sprintf("%d B", size)
	}
	value := float64(size)
	for _, unit := range []string{"KiB", "MiB", "GiB", "TiB", "PiB"} {
		value /= 1024
		if value < 1024 || unit == "PiB" {
			return fmt.Sprintf("%.2f %s", value, unit)
		}
	}
	return fmt.Sprintf("%d B", size)
}

func llamaDownloadProgress(files map[string]llamaFileProgress) string {
	var done, total int64
	for _, file := range files {
		if file.Total > 0 {
			done += min(max(file.Done, 0), file.Total)
			total += file.Total
		}
	}
	if total <= 0 {
		return ""
	}
	return fmt.Sprintf("%.0f%%  %s / %s", 100*float64(done)/float64(total), llamaBytes(done), llamaBytes(total))
}

func llamaEventProgress(data json.RawMessage) map[string]llamaFileProgress {
	var nested struct{ Progress map[string]llamaFileProgress }
	if json.Unmarshal(data, &nested) == nil && nested.Progress != nil {
		return nested.Progress
	}
	var files map[string]llamaFileProgress
	_ = json.Unmarshal(data, &files)
	return files
}

func (r llamaRouter) download(ctx context.Context, id string, progress func(string)) ([]llamaModel, error) {
	watchCtx, stop := context.WithCancel(ctx)
	defer stop()
	events := make(chan llamaDownloadEvent, 16)
	go r.watchDownload(watchCtx, id, events)
	if err := r.request(ctx, "", id, nil); err != nil {
		return nil, err
	}

	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	started := time.Now()
	polls := 0
	sawDownload := false
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case event := <-events:
			switch event.Event {
			case "download_failed":
				return nil, fmt.Errorf("llama.cpp could not download %q", id)
			case "download_finished":
				return r.list(ctx, true)
			case "download_progress":
				progress(llamaDownloadProgress(llamaEventProgress(event.Data)))
			}
		case <-ticker.C:
			models, err := r.list(ctx, false)
			if err != nil {
				return nil, err
			}
			polls++
			index := slices.IndexFunc(models, func(model llamaModel) bool { return model.ID == id })
			switch {
			case index >= 0 && models[index].Status.Failed:
				return nil, fmt.Errorf("llama.cpp could not download %q", id)
			case index >= 0 && models[index].Status.Value == "downloading":
				sawDownload = true
				progress(llamaDownloadProgress(models[index].Status.Progress))
			case index >= 0 && (sawDownload || polls >= 2):
				return r.list(ctx, true)
			case index < 0 && sawDownload:
				models, err = r.list(ctx, true)
				if err != nil {
					return nil, err
				}
				if !slices.ContainsFunc(models, func(model llamaModel) bool { return model.ID == id && !model.Status.Failed }) {
					return nil, fmt.Errorf("llama.cpp removed %q from the download catalog", id)
				}
				return models, nil
			case time.Since(started) > 30*time.Second:
				return nil, fmt.Errorf("llama.cpp has not reported a download for %q", id)
			}
		}
	}
}

func (c *commandSet) downloadLlamaModel(ctx context.Context, router llamaRouter, id string) (string, error) {
	const widget = "llama-download"
	_, err := c.ui.Submit(ctx, sdk.UIRequest{
		Method: sdk.UIWidget, WidgetKey: widget, WidgetLines: []string{"Downloading " + id + "  (Esc to cancel)"},
	})
	if err != nil {
		return "", err
	}
	defer c.ui.Submit(context.WithoutCancel(ctx), sdk.UIRequest{Method: sdk.UIWidget, WidgetKey: widget})
	last := ""
	models, err := router.download(ctx, id, func(detail string) {
		if detail == "" || detail == last {
			return
		}
		last = detail
		_, _ = c.ui.Submit(ctx, sdk.UIRequest{
			Method: sdk.UIWidget, WidgetKey: widget,
			WidgetLines: []string{"Downloading " + id + "  (Esc to cancel)", detail},
		})
	})
	if ctx.Err() != nil && err != nil {
		cancelCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := router.request(cancelCtx, "/unload", id, nil); err != nil {
			return "", redactAPIKeyError(fmt.Errorf("llama.cpp could not confirm cancellation for %q: %w", id, err), router.apiKey)
		}
		return "Download cancelled for " + id, nil
	}
	if err != nil {
		return "", redactAPIKeyError(err, router.apiKey)
	}
	if failed := slices.ContainsFunc(models, func(model llamaModel) bool {
		return model.ID == id && (model.Status.Failed || model.Status.Value == "downloading")
	}); failed {
		return "", errors.New("llama.cpp did not finish the download")
	}
	c.routes.saveLlamaCatalog(router, models)
	return "Downloaded " + id, nil
}
