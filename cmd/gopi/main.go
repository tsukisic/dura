package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/tsukisic/gopi/internal/cli"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := cli.RunExecutable(ctx, os.Args[0], os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil && !errors.Is(err, flag.ErrHelp) {
		code := 1
		var check *cli.AuthCheckExit
		if errors.As(err, &check) {
			code = check.Code
		}
		if check == nil || !check.Reported {
			fmt.Fprintln(os.Stderr, err)
		}
		os.Exit(code)
	}
}
