package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/tsukisic/gopi/pidurable"
)

const importDurableUsage = "gopi import-durable [--list | --conversation ID] SOURCE [DEST]"

func importDurableCommand(ctx context.Context, args []string, out, stderr io.Writer) error {
	flags := flag.NewFlagSet("import-durable", flag.ContinueOnError)
	flags.SetOutput(stderr)
	list := flags.Bool("list", false, "list source conversations as JSON")
	conversation := flags.String("conversation", "", "source conversation ID (optional when there is exactly one)")
	flags.Usage = func() {
		fmt.Fprintln(stderr, "Usage:", importDurableUsage)
		fmt.Fprintln(stderr, "Provide DEST when importing. The destination must be a new SQLite file.")
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		return err
	}
	explicitConversation := false
	flags.Visit(func(option *flag.Flag) {
		if option.Name == "conversation" {
			explicitConversation = true
		}
	})
	if *list && explicitConversation {
		return errors.New("--list and --conversation are mutually exclusive")
	}
	if explicitConversation && *conversation == "" {
		return errors.New("--conversation requires a nonempty ID")
	}
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	if *list {
		if flags.NArg() != 1 {
			return errors.New("usage: gopi import-durable --list SOURCE")
		}
		conversations, err := pidurable.List(ctx, flags.Arg(0))
		if err != nil {
			return err
		}
		return encoder.Encode(conversations)
	}
	if flags.NArg() != 2 {
		return errors.New("usage: gopi import-durable [--conversation ID] SOURCE DEST")
	}
	report, err := pidurable.Import(ctx, flags.Arg(0), flags.Arg(1), *conversation)
	if err != nil {
		return err
	}
	return encoder.Encode(report)
}
