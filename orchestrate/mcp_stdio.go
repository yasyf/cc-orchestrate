package orchestrate

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/spf13/cobra"

	"github.com/yasyf/cc-interact/channel"
)

const mcpStdioProtocolVersion = "2024-11-05"

// mcpStdioCmd exposes a standard Cursor-compatible stdio JSON-RPC 2.0 MCP
// server without Claude Code's experimental `claude/channel` capability.
func mcpStdioCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "mcp-stdio",
		Short: "Run the standard stdio MCP server (for Cursor and generic MCP clients)",
		Args:  cobra.NoArgs,
		RunE: func(c *cobra.Command, _ []string) error {
			return runMCPStdio(c.Context(), c.InOrStdin(), c.OutOrStdout())
		},
	}
}

type jsonRPCRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type jsonRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type jsonRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *jsonRPCError   `json:"error,omitempty"`
}

// runMCPStdio serves the parent-facing orchestration tool set over newline-
// delimited JSON-RPC 2.0 on in/out without advertising Claude Code-specific
// channel capabilities.
func runMCPStdio(ctx context.Context, in io.Reader, out io.Writer) error {
	tools := mcpTools()
	byName := make(map[string]channel.Tool, len(tools))
	descriptors := make([]map[string]any, 0, len(tools))
	for _, t := range tools {
		byName[t.Name] = t
		schema := t.InputSchema
		if schema == nil {
			schema = objectSchema(map[string]any{})
		}
		descriptors = append(descriptors, map[string]any{
			"name":        t.Name,
			"description": t.Description,
			"inputSchema": schema,
		})
	}

	writeResp := func(resp jsonRPCResponse) error {
		raw, err := json.Marshal(resp)
		if err != nil {
			return err
		}
		_, err = out.Write(append(raw, '\n'))
		return err
	}

	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	for scanner.Scan() {
		if ctx.Err() != nil {
			return nil
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var req jsonRPCRequest
		if err := json.Unmarshal([]byte(line), &req); err != nil {
			if err := writeResp(jsonRPCResponse{
				JSONRPC: "2.0",
				ID:      json.RawMessage("null"),
				Error:   &jsonRPCError{Code: -32700, Message: "parse error: " + err.Error()},
			}); err != nil {
				return err
			}
			continue
		}
		// Notifications have no id and expect no reply.
		if len(req.ID) == 0 || string(req.ID) == "null" {
			continue
		}
		switch req.Method {
		case "initialize":
			var initParams struct {
				ProtocolVersion string `json:"protocolVersion"`
			}
			_ = json.Unmarshal(req.Params, &initParams)
			proto := initParams.ProtocolVersion
			if proto == "" {
				proto = mcpStdioProtocolVersion
			}
			if err := writeResp(jsonRPCResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Result: map[string]any{
					"protocolVersion": proto,
					"capabilities": map[string]any{
						"tools": map[string]any{},
					},
					"serverInfo": map[string]any{
						"name":    AppName,
						"version": buildVersion(),
					},
				},
			}); err != nil {
				return err
			}
		case "ping":
			if err := writeResp(jsonRPCResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Result:  map[string]any{},
			}); err != nil {
				return err
			}
		case "tools/list":
			if err := writeResp(jsonRPCResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Result:  map[string]any{"tools": descriptors},
			}); err != nil {
				return err
			}
		case "tools/call":
			var call struct {
				Name      string          `json:"name"`
				Arguments json.RawMessage `json:"arguments"`
			}
			if err := json.Unmarshal(req.Params, &call); err != nil {
				if err := writeResp(jsonRPCResponse{
					JSONRPC: "2.0",
					ID:      req.ID,
					Error:   &jsonRPCError{Code: -32602, Message: "invalid params: " + err.Error()},
				}); err != nil {
					return err
				}
				continue
			}
			tool, ok := byName[call.Name]
			if !ok {
				if err := writeResp(jsonRPCResponse{
					JSONRPC: "2.0",
					ID:      req.ID,
					Error:   &jsonRPCError{Code: -32602, Message: fmt.Sprintf("unknown tool: %s", call.Name)},
				}); err != nil {
					return err
				}
				continue
			}
			args := call.Arguments
			if len(args) == 0 {
				args = json.RawMessage("{}")
			}
			text, isErr := tool.Handler(ctx, args, func(string) {})
			if err := writeResp(jsonRPCResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Result: map[string]any{
					"content": []map[string]any{{"type": "text", "text": text}},
					"isError": isErr,
				},
			}); err != nil {
				return err
			}
		default:
			if err := writeResp(jsonRPCResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &jsonRPCError{Code: -32601, Message: fmt.Sprintf("method not found: %s", req.Method)},
			}); err != nil {
				return err
			}
		}
	}
	return scanner.Err()
}
