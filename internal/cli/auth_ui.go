package cli

import (
	"context"
	"strings"

	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/sdk"
)

func runAuthUI(ctx context.Context, ui *sdk.UI, home, command, args string, registry *provider.Registry) (string, error) {
	if command != "auth" {
		args = strings.TrimSpace(command + " " + args)
	}
	return authSlash(ctx, args, home, registry, func(ctx context.Context) (string, error) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		call, err := ui.Submit(ctx, sdk.UIRequest{
			Method: sdk.UIInput, Title: "API key", Password: true,
		})
		if err != nil {
			return "", err
		}
		result := call.Wait()
		if result.Cancelled {
			return "", context.Canceled
		}
		return *result.Value, nil
	})
}
