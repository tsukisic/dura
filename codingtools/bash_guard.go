package codingtools

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// ErrDestructiveCommandBlocked is returned when the built-in bash guard blocks
// an obviously catastrophic command before execution (after any Hook rewrites).
var ErrDestructiveCommandBlocked = errors.New("codingtools: destructive bash command blocked")

// CheckDestructiveBashCommand inspects a shell command string (parsing shell
// quotes, command separators, subshells, and common command wrappers) and
// rejects catastrophic commands such as `rm -rf /|~|$HOME|..`, `mkfs*`,
// `dd of=/dev/*` (except /dev/null and /dev/zero), `git push --force|-f`
// (allowing `--force-with-lease`), and `git reset --hard`.
func CheckDestructiveBashCommand(command string) error {
	return checkDestructiveBashCommand(command, 0)
}

func checkDestructiveBashCommand(command string, depth int) error {
	const maxDepth = 8
	if depth > maxDepth || strings.TrimSpace(command) == "" {
		return nil
	}
	segments, subshells := parseShellSegments(command)
	for _, sub := range subshells {
		if err := checkDestructiveBashCommand(sub, depth+1); err != nil {
			return err
		}
	}
	for _, seg := range segments {
		if err := checkSegment(seg, depth); err != nil {
			return err
		}
	}
	return nil
}

// parseShellSegments tokenizes a shell string into command segments split by
// `;`, `&&`, `||`, `|`, `|&`, `&`, newlines, and grouping tokens `(`, `)`, `{`, `}`.
// Single-quoted strings are treated literally; double-quoted and unquoted
// command substitutions (`$(...)` and `` `...` ``) are extracted for recursive checks.
func parseShellSegments(src string) (segments [][]string, subshells []string) {
	var curSeg []string
	var curWord strings.Builder
	hasWord := false

	flushWord := func() {
		if hasWord {
			curSeg = append(curSeg, curWord.String())
			curWord.Reset()
			hasWord = false
		}
	}
	flushSeg := func() {
		flushWord()
		if len(curSeg) > 0 {
			segments = append(segments, curSeg)
			curSeg = nil
		}
	}

	n := len(src)
	for i := 0; i < n; {
		ch := src[i]
		switch {
		case ch == ' ' || ch == '\t' || ch == '\r':
			flushWord()
			i++

		case ch == '#':
			// Comment only starts at a word boundary outside quotes.
			if !hasWord {
				flushSeg()
				for i < n && src[i] != '\n' {
					i++
				}
			} else {
				curWord.WriteByte(ch)
				i++
			}

		case ch == '\n' || ch == ';' || ch == '(' || ch == ')':
			flushSeg()
			i++

		case ch == '{' || ch == '}':
			// `{` and `}` are only shell grouping boundaries when standing alone
			// (not inside `${HOME}` or brace expansions attached to a word).
			if !hasWord {
				flushSeg()
				i++
			} else {
				curWord.WriteByte(ch)
				i++
			}

		case ch == '|' || ch == '&':
			flushSeg()
			if i+1 < n && (src[i+1] == ch || (ch == '|' && src[i+1] == '&')) {
				i += 2
			} else {
				i++
			}

		case ch == '\'':
			hasWord = true
			i++
			for i < n && src[i] != '\'' {
				curWord.WriteByte(src[i])
				i++
			}
			if i < n && src[i] == '\'' {
				i++
			}

		case ch == '"':
			hasWord = true
			i++
			for i < n && src[i] != '"' {
				if src[i] == '\\' && i+1 < n {
					next := src[i+1]
					if next == '"' || next == '\\' || next == '$' || next == '`' || next == '\n' {
						if next != '\n' {
							curWord.WriteByte(next)
						}
						i += 2
						continue
					}
				}
				if src[i] == '$' && i+1 < n && src[i+1] == '(' {
					inner, nextIdx := extractDollarParen(src, i+2)
					subshells = append(subshells, inner)
					curWord.WriteString(src[i:nextIdx])
					i = nextIdx
					continue
				}
				if src[i] == '`' {
					inner, nextIdx := extractBacktick(src, i+1)
					subshells = append(subshells, inner)
					curWord.WriteString(src[i:nextIdx])
					i = nextIdx
					continue
				}
				curWord.WriteByte(src[i])
				i++
			}
			if i < n && src[i] == '"' {
				i++
			}

		case ch == '\\':
			if i+1 < n {
				if src[i+1] == '\n' {
					i += 2
					continue
				}
				hasWord = true
				curWord.WriteByte(src[i+1])
				i += 2
			} else {
				i++
			}

		case ch == '$' && i+1 < n && src[i+1] == '(':
			hasWord = true
			inner, nextIdx := extractDollarParen(src, i+2)
			subshells = append(subshells, inner)
			curWord.WriteString(src[i:nextIdx])
			i = nextIdx

		case ch == '`':
			hasWord = true
			inner, nextIdx := extractBacktick(src, i+1)
			subshells = append(subshells, inner)
			curWord.WriteString(src[i:nextIdx])
			i = nextIdx

		default:
			hasWord = true
			curWord.WriteByte(ch)
			i++
		}
	}
	flushSeg()
	return segments, subshells
}

func extractDollarParen(src string, start int) (string, int) {
	depth := 1
	i := start
	n := len(src)
	inSingle := false
	inDouble := false
	for i < n && depth > 0 {
		ch := src[i]
		if inSingle {
			if ch == '\'' {
				inSingle = false
			}
			i++
			continue
		}
		if ch == '\\' && i+1 < n {
			i += 2
			continue
		}
		if inDouble {
			if ch == '"' {
				inDouble = false
			}
			i++
			continue
		}
		switch ch {
		case '\'':
			inSingle = true
		case '"':
			inDouble = true
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return src[start:i], i + 1
			}
		}
		i++
	}
	return src[start:i], i
}

func extractBacktick(src string, start int) (string, int) {
	var b strings.Builder
	i := start
	n := len(src)
	for i < n {
		if src[i] == '\\' && i+1 < n {
			next := src[i+1]
			if next == '`' || next == '\\' || next == '$' {
				b.WriteByte(next)
				i += 2
				continue
			}
		}
		if src[i] == '`' {
			return b.String(), i + 1
		}
		b.WriteByte(src[i])
		i++
	}
	return b.String(), i
}

func isEnvAssignment(word string) bool {
	eq := strings.IndexByte(word, '=')
	if eq <= 0 {
		return false
	}
	for i := 0; i < eq; i++ {
		c := word[i]
		isLetter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isLetter {
			return false
		}
		if !isLetter && !isDigit {
			return false
		}
	}
	return true
}

func unwrapCommand(tokens []string) (string, []string) {
	i := 0
	for i < len(tokens) {
		// Skip leading VAR=val assignments.
		for i < len(tokens) && isEnvAssignment(tokens[i]) {
			i++
		}
		if i >= len(tokens) {
			return "", nil
		}
		base := filepath.Base(tokens[i])
		switch base {
		case "env":
			i++
			for i < len(tokens) {
				tok := tokens[i]
				if tok == "--" {
					i++
					break
				}
				if tok == "-u" || tok == "-C" || tok == "--unset" || tok == "--chdir" {
					i += 2
					continue
				}
				if strings.HasPrefix(tok, "-") && len(tok) > 1 {
					i++
					continue
				}
				if isEnvAssignment(tok) {
					i++
					continue
				}
				break
			}
		case "sudo":
			i++
			for i < len(tokens) {
				tok := tokens[i]
				if tok == "--" {
					i++
					break
				}
				if tok == "-u" || tok == "-g" || tok == "-p" || tok == "-C" || tok == "-D" || tok == "-h" || tok == "-r" || tok == "-t" || tok == "-U" {
					i += 2
					continue
				}
				if strings.HasPrefix(tok, "-") && len(tok) > 1 {
					i++
					continue
				}
				if isEnvAssignment(tok) {
					i++
					continue
				}
				break
			}
		case "command":
			i++
			for i < len(tokens) {
				tok := tokens[i]
				if tok == "--" {
					i++
					break
				}
				if tok == "-p" || tok == "-v" || tok == "-V" {
					i++
					continue
				}
				break
			}
		case "builtin", "nohup", "exec":
			i++
			if i < len(tokens) && tokens[i] == "--" {
				i++
			}
		case "nice":
			i++
			for i < len(tokens) {
				tok := tokens[i]
				if tok == "--" {
					i++
					break
				}
				if tok == "-n" {
					i += 2
					continue
				}
				if strings.HasPrefix(tok, "-") && len(tok) > 1 {
					i++
					continue
				}
				break
			}
		case "time":
			i++
			for i < len(tokens) && strings.HasPrefix(tokens[i], "-") {
				tok := tokens[i]
				i++
				if tok == "--" {
					break
				}
			}
		default:
			return base, tokens[i+1:]
		}
	}
	return "", nil
}

func checkSegment(tokens []string, depth int) error {
	cmd, args := unwrapCommand(tokens)
	if cmd == "" {
		return nil
	}
	switch {
	case cmd == "sh" || cmd == "bash" || cmd == "zsh" || cmd == "dash" || cmd == "ksh":
		return checkSubshellInvocation(args, depth)
	case cmd == "rm":
		return checkDestructiveRm(args)
	case cmd == "mkfs" || strings.HasPrefix(cmd, "mkfs."):
		return fmt.Errorf("%w: filesystem formatting command %q is prohibited", ErrDestructiveCommandBlocked, cmd)
	case cmd == "dd":
		return checkDestructiveDD(args)
	case cmd == "git":
		return checkDestructiveGit(args)
	}
	return nil
}

func checkSubshellInvocation(args []string, depth int) error {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return nil
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			return nil
		}
		if arg == "-c" || (!strings.HasPrefix(arg, "--") && strings.ContainsRune(arg[1:], 'c')) {
			if i+1 < len(args) {
				return checkDestructiveBashCommand(args[i+1], depth+1)
			}
			return nil
		}
	}
	return nil
}

func checkDestructiveRm(args []string) error {
	var (
		recursive bool
		force     bool
		endFlags  bool
		targets   []string
	)
	for _, arg := range args {
		if !endFlags && arg == "--" {
			endFlags = true
			continue
		}
		if !endFlags && strings.HasPrefix(arg, "-") && len(arg) > 1 {
			if strings.HasPrefix(arg, "--") {
				switch arg {
				case "--recursive":
					recursive = true
				case "--force":
					force = true
				}
			} else {
				for _, r := range arg[1:] {
					switch r {
					case 'r', 'R':
						recursive = true
					case 'f':
						force = true
					}
				}
			}
			continue
		}
		targets = append(targets, arg)
	}
	if !recursive || !force {
		return nil
	}
	homeDir, _ := os.UserHomeDir()
	homeDir = filepath.Clean(homeDir)
	for _, rawTarget := range targets {
		if isCatastrophicRmTarget(rawTarget, homeDir) {
			return fmt.Errorf("%w: recursive forced rm targeting %q is prohibited", ErrDestructiveCommandBlocked, rawTarget)
		}
	}
	return nil
}

func collapseSlashes(s string) string {
	for strings.Contains(s, "//") {
		s = strings.ReplaceAll(s, "//", "/")
	}
	return s
}

func isCatastrophicRmTarget(raw, homeDir string) bool {
	t := strings.TrimSpace(raw)
	if t == "" {
		return false
	}
	t = collapseSlashes(t)
	if len(t) > 1 {
		t = strings.TrimRight(t, "/")
	}
	switch t {
	case "/", "/*", "/.", "/..",
		"~", "~/*", "~/.",
		"$HOME", "$HOME/*", "$HOME/.",
		"${HOME}", "${HOME}/*", "${HOME}/.":
		return true
	}
	if homeDir != "" && homeDir != "." && homeDir != "/" {
		if t == homeDir || t == homeDir+"/*" || t == homeDir+"/." {
			return true
		}
	}
	// Check normalized path for root escape (`..`, `../..`, `/foo/..`, `/foo/../*`).
	clean := filepath.Clean(t)
	if clean == "/" || clean == "/*" || clean == ".." || strings.HasPrefix(clean, "../") {
		return true
	}
	if homeDir != "" && homeDir != "." && homeDir != "/" && (clean == homeDir || clean == homeDir+"/*") {
		return true
	}
	return false
}

func checkDestructiveDD(args []string) error {
	for _, arg := range args {
		if val, ok := strings.CutPrefix(arg, "of="); ok {
			clean := filepath.Clean(strings.TrimSpace(val))
			if strings.HasPrefix(clean, "/dev/") && clean != "/dev/null" && clean != "/dev/zero" {
				return fmt.Errorf("%w: dd writing directly to device %q is prohibited", ErrDestructiveCommandBlocked, val)
			}
		}
	}
	return nil
}

func checkDestructiveGit(args []string) error {
	// Skip global git flags to locate the subcommand.
	i := 0
	for i < len(args) {
		arg := args[i]
		if !strings.HasPrefix(arg, "-") {
			break
		}
		if arg == "-C" || arg == "-c" || arg == "--git-dir" || arg == "--work-tree" || arg == "--namespace" || arg == "--config-env" {
			i += 2
			continue
		}
		i++
	}
	if i >= len(args) {
		return nil
	}
	sub := args[i]
	rest := args[i+1:]
	switch sub {
	case "push":
		for _, arg := range rest {
			if arg == "--" {
				break
			}
			if arg == "-f" || arg == "--force" {
				return fmt.Errorf("%w: git push --force/-f is prohibited (use --force-with-lease instead)", ErrDestructiveCommandBlocked)
			}
			if strings.HasPrefix(arg, "-") && !strings.HasPrefix(arg, "--") && strings.ContainsRune(arg[1:], 'f') {
				return fmt.Errorf("%w: git push -f is prohibited (use --force-with-lease instead)", ErrDestructiveCommandBlocked)
			}
		}
	case "reset":
		for _, arg := range rest {
			if arg == "--" {
				break
			}
			if arg == "--hard" {
				return fmt.Errorf("%w: git reset --hard is prohibited", ErrDestructiveCommandBlocked)
			}
		}
	}
	return nil
}
