package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

// NewServer registers the Perilea tools backed by client.
func NewServer(client transport.HubHandler, version string) *mcp.Server {
	if version == "" {
		version = "dev"
	}
	server := mcp.NewServer(&mcp.Implementation{Name: "perilea", Version: version}, nil)
	registerTools(server, client)
	return server
}

// Serve runs the Perilea MCP server over a persistent transport.
func Serve(ctx context.Context, client transport.HubHandler, version string, t mcp.Transport) error {
	return NewServer(client, version).Run(ctx, t)
}

// ServeStdio runs the Perilea MCP server on standard input and output.
func ServeStdio(ctx context.Context, client transport.HubHandler, version string) error {
	return Serve(ctx, client, version, &mcp.StdioTransport{})
}

// ServeStdioForHub resolves a Hub Unix socket or HTTP address and serves MCP over stdio.
func ServeStdioForHub(ctx context.Context, hubHome, hubAddr, version string) error {
	client, err := hubClientForAddress(hubHome, hubAddr)
	if err != nil {
		return err
	}
	return ServeStdio(ctx, client, version)
}

func hubClientForAddress(hubHome, hubAddr string) (*transport.HubClient, error) {
	addr := strings.TrimSpace(hubAddr)
	if addr == "" {
		if strings.TrimSpace(hubHome) == "" {
			return nil, fmt.Errorf("%w: hub home or hub address is required", domain.ErrInvalidArgument)
		}
		return transport.NewHubClient(filepath.Join(hubHome, "hub.sock")), nil
	}
	if strings.HasPrefix(addr, "http://") || strings.HasPrefix(addr, "https://") {
		return transport.NewHubClientWithHTTP(addr, &http.Client{}), nil
	}
	sock := strings.TrimPrefix(addr, "unix://")
	if sock == "" {
		return nil, fmt.Errorf("%w: hub socket address is empty", domain.ErrInvalidArgument)
	}
	return transport.NewHubClient(sock), nil
}

// Use the riskiest operation a tool can perform, including commands it schedules.
type toolEffect int

const (
	destructive toolEffect = iota
	readOnly
)

func addTool[In, Out any](server *mcp.Server, effect toolEffect, name, description string, call func(context.Context, In) (Out, error)) {
	tool := &mcp.Tool{Name: name, Description: description, Annotations: &mcp.ToolAnnotations{
		ReadOnlyHint:    effect == readOnly,
		DestructiveHint: new(effect == destructive),
		IdempotentHint:  effect == readOnly,
	}}
	mcp.AddTool[In, any](server, tool, func(ctx context.Context, _ *mcp.CallToolRequest, in In) (*mcp.CallToolResult, any, error) {
		out, err := call(ctx, in)
		if err != nil {
			return nil, nil, err
		}
		data, err := json.Marshal(out)
		if err != nil {
			return nil, nil, err
		}
		result := &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(data)}}}
		if sync, ok := any(out).(transport.SyncNodeResponse); ok {
			for _, node := range sync.Results {
				if !node.OK {
					result.IsError = true
					break
				}
			}
		}
		return result, nil, nil
	})
}
