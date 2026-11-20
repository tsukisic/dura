// Package mcptools connects approved MCP configurations to GoPi tools.
//
// Open(ctx, cwd, paths) accepts configuration paths in low-to-high precedence
// order. Pass resources.Resources.MCPPaths to reuse the CLI's effective project
// trust decision. Relative config paths and server cwd resolve from cwd.
// An empty path list opens an empty manager.
//
// Tools returns the model's direct tools, the tool_search entry point when
// deferred tools exist, and MCP resource tools when a server advertises them.
// DirectTools and ResourceTools return those groups individually. Use
// DiscoveryTool(onSelect) in place of the default tool_search to pass its
// matches to the host. DeferredTools resolves the names into tool handles
// the host can register for a subsequent model request. Catalog, CodemodeTools
// and Call serve script hosts, with Call returning the full MCP result.
//
// Reload prepares a new set of connections from the supplied paths, switches
// the current catalog in one step and drains already admitted calls on the
// previous connections. Read Tools again after a reload and install that
// snapshot through the host's tool registry. To retain the previous tools
// for an entire model request, open a separate manager, install its tools,
// then close the old manager after the host's request drain completes.
// Close drains all admitted MCP calls.
package mcptools
