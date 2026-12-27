package cli

import (
	"context"
	"io"
	"os"

	"github.com/tsukisic/dura/internal/acpproxy"
	"github.com/tsukisic/dura/internal/duraenv"
)

func isACPExecutableName(execName string) bool {
	return acpproxy.IsExecutableName(execName)
}

func acpCommand(ctx context.Context, args []string, in, out *os.File, stderr io.Writer) error {
	var reader io.Reader
	if in != nil {
		reader = in
	}
	var writer io.Writer
	if out != nil {
		writer = out
	}
	return acpproxy.Run(ctx, args, reader, writer, stderr)
}

func duraBuildVersion() string {
	return duraenv.BuildVersion()
}
