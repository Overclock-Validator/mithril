package rpcserver

import (
	"regexp"
	"testing"

	"github.com/stretchr/testify/require"
)

// Solana's Rust client parses a context's apiVersion as a semantic version.
func TestAPIVersionIsSemantic(t *testing.T) {
	require.Regexp(t, regexp.MustCompile(`^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?$`), accountContext(1).ApiVersion)
}
