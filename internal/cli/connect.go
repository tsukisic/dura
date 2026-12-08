package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/tsukisic/dura/provider"
)

const connectUsage = "usage: dura connect URL [--provider NAME] [--api API] [--api-key-env VAR]"

func connectCommand(ctx context.Context, args []string, out, stderr io.Writer) error {
	var profile provider.EndpointProfile
	flags := flag.NewFlagSet("connect", flag.ContinueOnError)
	flags.SetOutput(stderr)
	name := flags.String("provider", "gateway", "personal provider name")
	api := flags.String("api", "", "fallback API for models without a native endpoint")
	flags.StringVar(&profile.APIKeyEnv, "api-key-env", "", "environment variable bound to this endpoint")
	flags.Usage = func() { _, _ = fmt.Fprintln(stderr, connectUsage) }
	options, urls := splitArguments(flags, args)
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
	count, err := provider.ConnectEndpoint(ctx, home, *name, profile, nil)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "Connected %s and discovered %d models\n", *name, count)
	return err
}
