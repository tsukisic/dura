package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/tsukisic/gopi/provider"
)

const connectUsage = "Usage: gopi connect URL [--provider NAME] [--api API] [--api-key-env VAR]"

func connectCommand(ctx context.Context, args []string, out, stderr io.Writer) error {
	var profile provider.EndpointProfile
	flags := flag.NewFlagSet("connect", flag.ContinueOnError)
	flags.SetOutput(stderr)
	name := flags.String("provider", "gateway", "personal provider name")
	api := flags.String("api", "", "fallback API for models without a native endpoint")
	flags.StringVar(&profile.APIKeyEnv, "api-key-env", "", "environment variable bound to this endpoint")
	flags.Usage = func() { fmt.Fprintln(stderr, connectUsage) }
	options, urls := splitArguments(flags, args, false)
	if err := flags.Parse(options); err != nil {
		return err
	}
	if len(urls) != 1 {
		return errors.New(connectUsage)
	}
	home, err := agentHome()
	if err != nil {
		return err
	}
	profile.BaseURL, profile.API = urls[0], provider.API(*api)
	count, err := provider.ConnectEndpoint(ctx, home, *name, profile, endpointKey(home))
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "Connected %s and discovered %d models\n", *name, count)
	return err
}

func endpointKey(home string) provider.EndpointKey {
	return func(name, baseURL string) (string, error) {
		scope, err := newAPIKeyScope(name, baseURL)
		if err != nil {
			return "", err
		}
		return readStoredAPIKey(scope.path(home))
	}
}

func refreshModelEndpoints(ctx context.Context, opts options, home string, stderr io.Writer) error {
	if !opts.offline && (opts.listModels || !opts.explicitEndpoint()) {
		if err := provider.RefreshEndpointCatalogs(ctx, home, endpointKey(home)); err != nil && ctx.Err() == nil {
			fmt.Fprintln(stderr, err)
		}
	}
	return ctx.Err()
}
