package tui

import (
	"net/url"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/charmbracelet/x/ansi"
	"github.com/yuin/goldmark/util"
)

func markdownLinkDestination(source []byte) string {
	return string(util.ResolveEntityNames(util.ResolveNumericReferences(util.UnescapePunctuations(source))))
}

func resolveMarkdownLink(destination, cwd string) *url.URL {
	decoded, err := url.PathUnescape(destination)
	if err != nil || !utf8.ValidString(decoded) || strings.ContainsFunc(decoded, unicode.IsControl) {
		return nil
	}
	link, err := url.Parse(destination)
	if err != nil {
		return nil
	}
	switch link.Scheme {
	case "http", "https":
		if link.Hostname() == "" {
			return nil
		}
	case "mailto":
		if link.Opaque == "" {
			return nil
		}
	case "file":
		if (link.Host != "" && !strings.EqualFold(link.Host, "localhost")) ||
			link.User != nil || !filepath.IsAbs(link.Path) {
			return nil
		}
		link.Host, link.OmitHost = "", false
	case "":
		if link.Path == "" || strings.HasPrefix(destination, "//") {
			return nil
		}
		if !filepath.IsAbs(link.Path) {
			if !filepath.IsAbs(cwd) {
				return nil
			}
			link.Path = filepath.Join(cwd, link.Path)
		}
		link.Scheme = "file"
	default:
		return nil
	}
	if link.Scheme == "file" {
		link.Path = filepath.ToSlash(link.Path)
		link.RawPath = ""
	}
	return link
}

func markdownLinkURI(link *url.URL) string {
	if link == nil {
		return ""
	}
	uri := link.String()
	// URL.String leaves query and opaque data as supplied. Encode any spaces
	// and non-ASCII bytes before using the result as an OSC payload.
	var ascii strings.Builder
	for _, char := range uri {
		if char <= ' ' || char >= 0x7f {
			ascii.WriteString(url.PathEscape(string(char)))
		} else {
			ascii.WriteRune(char)
		}
	}
	// The terminal renderer parses OSC data with a 4 KiB buffer, including
	// the two semicolons before the destination.
	if ascii.Len() > 4096-2 {
		return ""
	}
	return ascii.String()
}

func markdownAutoLinkLabel(link *url.URL, fallback string) string {
	if link == nil || (link.Scheme != "http" && link.Scheme != "https") {
		return fallback
	}
	label := link.Host + strings.TrimSuffix(link.EscapedPath(), "/")
	if link.RawQuery != "" || link.ForceQuery || link.Fragment != "" {
		label += "…"
	}
	return ansi.Truncate(label, 48, "…")
}
