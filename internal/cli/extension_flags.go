package cli

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"github.com/tsukisic/gopi/extensions"
)

func checkExtensionFlags(f *flag.FlagSet, specs []extensions.Flag) error {
	for _, spec := range specs {
		if spec.Name == "help" || spec.Name == "h" || f.Lookup(spec.Name) != nil {
			return fmt.Errorf("extension %s: --%s conflicts with a built-in flag", spec.Source, spec.Name)
		}
	}
	return nil
}

func addExtensionFlags(f *flag.FlagSet, specs []extensions.Flag, stderr io.Writer) error {
	if err := checkExtensionFlags(f, specs); err != nil {
		return err
	}
	if len(specs) == 0 {
		return nil
	}
	f.Usage = func() {
		builtins := options{engine: f.Lookup("engine").DefValue}
		newOptionsFlagSet(&builtins, stderr).Usage()
		fmt.Fprintln(stderr, "\nExtension options")
		for _, spec := range specs {
			form := "--" + spec.Name
			if spec.Type == "string" {
				form += " string"
			}
			fmt.Fprintf(stderr, "  %s\n    \t%s (default %s)\n", form, spec.Description, spec.Default)
		}
	}
	for _, spec := range specs {
		if spec.Type == "bool" {
			var value bool
			_ = json.Unmarshal(spec.Default, &value)
			f.Bool(spec.Name, value, spec.Description)
		} else {
			var value string
			_ = json.Unmarshal(spec.Default, &value)
			f.String(spec.Name, value, spec.Description)
		}
	}
	return nil
}

func extensionFlagOverrides(f *flag.FlagSet, specs []extensions.Flag) extensions.FlagOverrides {
	result := make(extensions.FlagOverrides)
	f.Visit(func(option *flag.Flag) {
		for _, spec := range specs {
			if spec.Name == option.Name {
				if result[spec.Source] == nil {
					result[spec.Source] = make(map[string]any)
				}
				result[spec.Source][spec.Name] = option.Value.(flag.Getter).Get()
				break
			}
		}
	})
	return result
}

func splitOption(arg string) (name string, inline bool) {
	if arg == "-" || arg == "--" || !strings.HasPrefix(arg, "-") {
		return "", false
	}
	name, _, inline = strings.Cut(strings.TrimPrefix(strings.TrimPrefix(arg, "-"), "-"), "=")
	return name, inline
}

func boolOption(f *flag.Flag) bool {
	b, ok := f.Value.(interface{ IsBoolFlag() bool })
	return ok && b.IsBoolFlag()
}

// splitArguments keeps command-owned arguments and everything after -- literal.
// During bootstrap the types of extension options are still unknown.
func splitArguments(f *flag.FlagSet, args []string, bootstrap bool) (flags, operands []string) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			operands = append(operands, args[i+1:]...)
			break
		}
		name, inline := splitOption(arg)
		if name == "" {
			if len(operands) == 0 && (isPackageCommand(arg) || (i == 0 && (arg == "auth" || arg == "mcp"))) {
				operands = append(operands, args[i:]...)
				break
			}
			operands = append(operands, arg)
			continue
		}
		flags = append(flags, arg)
		if inline || i+1 == len(args) {
			continue
		}
		opt := f.Lookup(name)
		if opt != nil && !boolOption(opt) || bootstrap && opt == nil && !strings.HasPrefix(args[i+1], "-") {
			i++
			flags = append(flags, args[i])
		}
	}
	return flags, operands
}

func validateExtensionFlagSyntax(f *flag.FlagSet, args []string, specs []extensions.Flag) error {
	for i := 0; i < len(args); i++ {
		name, inline := splitOption(args[i])
		if name == "" {
			break
		}
		opt := f.Lookup(name)
		if opt == nil {
			break // The parser reports help or an unknown option.
		}
		extension := slices.ContainsFunc(specs, func(s extensions.Flag) bool { return s.Name == name })
		if extension && !strings.HasPrefix(args[i], "--") {
			return fmt.Errorf("extension flag --%s requires a long option", name)
		}
		if !inline && !boolOption(opt) {
			i++
			if extension && i < len(args) && strings.HasPrefix(args[i], "-") {
				return fmt.Errorf("use --%s=value for an extension flag value beginning with '-'", name)
			}
		}
	}
	return nil
}

// bootstrapOptions identifies loading directives before extension flags are known.
func bootstrapOptions(args []string) (options, bool, error) {
	var o options
	f := newOptionsFlagSet(&o, io.Discard)
	flags, operands := splitArguments(f, args, true)
	var known []string
	var unknown, help, ambiguous bool
	for i := 0; i < len(flags); i++ {
		arg := flags[i]
		name, inline := splitOption(arg)
		if name == "help" || name == "h" {
			help = true
			continue
		}
		opt := f.Lookup(name)
		if opt == nil {
			unknown = true
			if !inline && i+1 < len(flags) && !strings.HasPrefix(flags[i+1], "-") {
				// Only the extension can distinguish a string value from
				// the first positional argument after a boolean flag.
				ambiguous = true
				i++
			}
			continue
		}
		if ambiguous && slices.Contains([]string{"extension", "e", "a", "approve", "na", "no-approve", "no-extensions", "trust", "mode", "print", "p", "list-models"}, name) {
			return o, false, fmt.Errorf("put --%s before extension flags or use --name=value for the preceding extension flag", name)
		}
		known = append(known, arg)
		if !inline && !boolOption(opt) && i+1 < len(flags) {
			i++
			known = append(known, flags[i])
		}
	}
	if err := f.Parse(known); err != nil {
		return o, false, err
	}
	o.args = operands
	if o.approve && o.ignoreProject {
		return o, false, errors.New("choose either --approve or --no-approve")
	}
	if o.trust != "" && o.trust != "yes" && o.trust != "no" {
		return o, false, fmt.Errorf("trust expects yes or no")
	}
	if help {
		o.helpRequested = true
		// Parsing help never saves the requested trust decision.
		if o.trust == "yes" {
			o.trust = ""
		}
		return o, true, nil
	}
	if unknown {
		return o, true, nil
	}
	if o.version || o.exportPath != "" || (o.trust != "" && len(o.args) == 0) {
		return o, false, nil
	}
	if (len(args) != 0 && (args[0] == "auth" || args[0] == "mcp")) ||
		(len(o.args) != 0 && slices.Contains([]string{"install", "remove", "uninstall", "list", "update", "config"}, o.args[0])) {
		return o, false, nil
	}
	return o, true, nil
}

func (o options) frontendMode(in, out *os.File) string {
	mode := o.mode
	if mode == "auto" || (mode == "text" && !o.print) {
		if !o.print && isTerminal(in) && isTerminal(out) {
			return "tui"
		}
		return "text"
	}
	return mode
}

