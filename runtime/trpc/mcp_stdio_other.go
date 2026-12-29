//go:build !windows

package trpcruntime

import trpcmcp "trpc.group/trpc-go/trpc-agent-go/tool/mcp"

func newStdioMCPToolSet(cfg trpcmcp.ConnectionConfig, options ...trpcmcp.ToolSetOption) mcpToolSet {
	return trpcmcp.NewMCPToolSet(cfg, options...)
}
