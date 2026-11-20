package mcptools

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tsukisic/gopi/agent"
)

type Resource struct {
	Server string `json:"server"`
	*mcp.Resource
}

type ResourceTemplate struct {
	Server string `json:"server"`
	*mcp.ResourceTemplate
}

type ResourcePage struct {
	Resources  []Resource `json:"resources"`
	NextCursor string     `json:"nextCursor,omitempty"`
}

type ResourceTemplatePage struct {
	Templates  []ResourceTemplate `json:"resourceTemplates"`
	NextCursor string             `json:"nextCursor,omitempty"`
}

// ListResources lists a server's page. An empty server lists all resources.
func (m *Manager) ListResources(ctx context.Context, server, cursor string) (ResourcePage, error) {
	return m.listResources(ctx, nil, server, cursor)
}

// ListResourceTemplates lists a server's page. An empty server lists all templates.
func (m *Manager) ListResourceTemplates(ctx context.Context, server, cursor string) (ResourceTemplatePage, error) {
	return m.listTemplates(ctx, nil, server, cursor)
}

// ReadResource returns the protocol contents of one server URI.
func (m *Manager) ReadResource(ctx context.Context, server, uri string) (*mcp.ReadResourceResult, error) {
	return m.readResource(ctx, nil, server, uri)
}

type resourceServer struct {
	name   string
	server *server
}

func (m *Manager) acquireResourceServers(expected *generation, name, cursor string) ([]resourceServer, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	g, err := m.generationLocked(expected)
	if err != nil {
		return nil, err
	}
	if name != "" {
		if s := g.servers[name]; s != nil && s.resources {
			s.calls.Add(1)
			return []resourceServer{{name, s}}, nil
		}
		return nil, fmt.Errorf("%w: resource server %q", ErrUnknown, name)
	}
	if cursor != "" {
		return nil, errors.New("specify the server that issued the cursor")
	}
	var servers []resourceServer
	for _, name := range g.order {
		if s := g.servers[name]; s.resources {
			s.calls.Add(1)
			servers = append(servers, resourceServer{name, s})
		}
	}
	return servers, nil
}

func (m *Manager) listResources(ctx context.Context, expected *generation, name, cursor string) (ResourcePage, error) {
	servers, err := m.acquireResourceServers(expected, name, cursor)
	if err != nil {
		return ResourcePage{}, err
	}
	for _, entry := range servers {
		defer entry.server.calls.Done()
	}
	page := ResourcePage{Resources: []Resource{}}
	for _, entry := range servers {
		key, s := entry.name, entry.server
		params := &mcp.ListResourcesParams{Cursor: cursor}
		if name != "" {
			ctx, cancel := context.WithTimeout(ctx, s.config.timeout())
			defer cancel()
			result, err := s.session.ListResources(ctx, params)
			if err != nil {
				return ResourcePage{}, err
			}
			for _, resource := range result.Resources {
				page.Resources = append(page.Resources, Resource{Server: key, Resource: resource})
			}
			page.NextCursor = result.NextCursor
			return page, nil
		}
		err := func() error {
			ctx, cancel := context.WithTimeout(ctx, s.config.timeout())
			defer cancel()
			for resource, err := range s.session.Resources(ctx, params) {
				if err != nil {
					return err
				}
				page.Resources = append(page.Resources, Resource{Server: key, Resource: resource})
			}
			return nil
		}()
		if err != nil {
			return ResourcePage{}, fmt.Errorf("list resources on %q: %w", key, err)
		}
	}
	return page, nil
}

func (m *Manager) listTemplates(ctx context.Context, expected *generation, name, cursor string) (ResourceTemplatePage, error) {
	servers, err := m.acquireResourceServers(expected, name, cursor)
	if err != nil {
		return ResourceTemplatePage{}, err
	}
	for _, entry := range servers {
		defer entry.server.calls.Done()
	}
	page := ResourceTemplatePage{Templates: []ResourceTemplate{}}
	for _, entry := range servers {
		key, s := entry.name, entry.server
		params := &mcp.ListResourceTemplatesParams{Cursor: cursor}
		if name != "" {
			ctx, cancel := context.WithTimeout(ctx, s.config.timeout())
			defer cancel()
			result, err := s.session.ListResourceTemplates(ctx, params)
			if err != nil {
				return ResourceTemplatePage{}, err
			}
			for _, template := range result.ResourceTemplates {
				page.Templates = append(page.Templates, ResourceTemplate{Server: key, ResourceTemplate: template})
			}
			page.NextCursor = result.NextCursor
			return page, nil
		}
		err := func() error {
			ctx, cancel := context.WithTimeout(ctx, s.config.timeout())
			defer cancel()
			for template, err := range s.session.ResourceTemplates(ctx, params) {
				if err != nil {
					return err
				}
				page.Templates = append(page.Templates, ResourceTemplate{Server: key, ResourceTemplate: template})
			}
			return nil
		}()
		if err != nil {
			return ResourceTemplatePage{}, fmt.Errorf("list templates on %q: %w", key, err)
		}
	}
	return page, nil
}

func (m *Manager) readResource(ctx context.Context, expected *generation, name, uri string) (*mcp.ReadResourceResult, error) {
	if name == "" {
		return nil, fmt.Errorf("%w: resource server %q", ErrUnknown, name)
	}
	servers, err := m.acquireResourceServers(expected, name, "")
	if err != nil {
		return nil, err
	}
	s := servers[0].server
	defer s.calls.Done()
	if uri == "" {
		return nil, errors.New("resource URI is required")
	}
	ctx, cancel := context.WithTimeout(ctx, s.config.timeout())
	defer cancel()
	return s.session.ReadResource(ctx, &mcp.ReadResourceParams{URI: uri})
}

func (m *Manager) resourceTools(g *generation, startup *Startup) []agent.Tool {
	const listingSchema = `{"type":"object","properties":{"server":{"type":"string"},"cursor":{"type":"string"}},"additionalProperties":false}`
	const readingSchema = `{"type":"object","properties":{"server":{"type":"string"},"uri":{"type":"string"}},"required":["server","uri"],"additionalProperties":false}`
	return []agent.Tool{
		resourceTool("list_mcp_resources", "List MCP resources, optionally for one server.", listingSchema, startup,
			func(ctx context.Context, input resourceInput) ([]agent.Block, error) {
				page, err := m.listResources(ctx, g, input.Server, input.Cursor)
				if err != nil {
					return nil, err
				}
				return jsonBlocks(page)
			}),
		resourceTool("list_mcp_resource_templates", "List MCP resource URI templates, optionally for one server.", listingSchema, startup,
			func(ctx context.Context, input resourceInput) ([]agent.Block, error) {
				page, err := m.listTemplates(ctx, g, input.Server, input.Cursor)
				if err != nil {
					return nil, err
				}
				return jsonBlocks(page)
			}),
		resourceTool("read_mcp_resource", "Read an MCP resource by server and URI.", readingSchema, startup,
			func(ctx context.Context, input resourceInput) ([]agent.Block, error) {
				result, err := m.readResource(ctx, g, input.Server, input.URI)
				if err != nil {
					return nil, err
				}
				var blocks []agent.Block
				for _, content := range result.Contents {
					block, err := resourceBlock(content)
					if err != nil {
						return nil, err
					}
					blocks = append(blocks, block)
				}
				return blocks, nil
			}),
	}
}

type resourceInput struct {
	Server string
	Cursor string
	URI    string
}

func resourceTool(name, description, schema string, startup *Startup, handle func(context.Context, resourceInput) ([]agent.Block, error)) agent.Tool {
	return localTool{
		spec: agent.ToolSpec{Name: name, Description: description, Parameters: json.RawMessage(schema)},
		run: func(ctx context.Context, args json.RawMessage) ([]agent.Block, error) {
			var input resourceInput
			if err := json.Unmarshal(args, &input); err != nil {
				return nil, err
			}
			if startup != nil {
				if err := startup.Wait(ctx, "", input.Server, nil); err != nil {
					return nil, err
				}
			}
			return handle(ctx, input)
		},
	}
}

func jsonBlock(value any) (agent.Block, error) {
	data, err := json.Marshal(value)
	return agent.Block{Type: "text", Text: string(data)}, err
}

func jsonBlocks(value any) ([]agent.Block, error) {
	block, err := jsonBlock(value)
	if err != nil {
		return nil, err
	}
	return []agent.Block{block}, nil
}

func resourceBlock(content *mcp.ResourceContents) (agent.Block, error) {
	if content == nil {
		return agent.Block{}, errors.New("MCP returned empty resource content")
	}
	if content.Blob == nil {
		return agent.Block{Type: "text", Text: content.Text}, nil
	}
	if strings.HasPrefix(content.MIMEType, "image/") {
		return imageBlock(content.MIMEType, content.Blob), nil
	}
	return jsonBlock(content)
}

func imageBlock(mime string, data []byte) agent.Block {
	return agent.Block{Type: "image", MIMEType: mime, Data: base64.StdEncoding.EncodeToString(data)}
}
