// Package mcpwire defines the node endpoint identities consumed by MCP.
package mcpwire

const (
	EndpointHeader       = "X-Mithril-Endpoint"
	MetricsEndpoint      = "metrics-v1"
	PprofEndpoint        = "pprof-v1"
	MCPProfileEndpoint   = "mcp-pprof-v1"
	HeapProfilePath      = "/mithril/pprof/heap"
	CPUProfilePath       = "/mithril/pprof/profile"
	MaxCPUProfileSeconds = 30
)
