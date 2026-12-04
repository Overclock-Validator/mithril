package rpcclient

import (
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/gagliardetto/solana-go/rpc"
)

func TestSanitizeEndpointForDisplay(t *testing.T) {
	const raw = "HTTPS://user:password@rpc.example.com:8899/private/path?api-key=secret#fragment"
	if got, want := SanitizeEndpointForDisplay(raw), "https://rpc.example.com:8899"; got != want {
		t.Fatalf("SanitizeEndpointForDisplay() = %q, want %q", got, want)
	}
	for _, raw := range []string{"not a URL with SECRET", "ftp://user:secret@example.com/private"} {
		if got := SanitizeEndpointForDisplay(raw); got != "[configured endpoint]" {
			t.Fatalf("SanitizeEndpointForDisplay(%q) = %q", raw, got)
		}
	}
}

func TestSanitizeErrorForDisplay(t *testing.T) {
	err := errors.New("request failed: POST HTTPS://user:password@rpc.example.com:8899/private/path?api-key=QUERY_SECRET#fragment Authorization: Bearer BEARER_SECRET token=TOKEN_SECRET")
	got := SanitizeErrorForDisplay(err)
	for _, secret := range []string{"user", "password", "private", "QUERY_SECRET", "fragment", "BEARER_SECRET", "TOKEN_SECRET"} {
		if strings.Contains(got, secret) {
			t.Fatalf("secret %q leaked in %q", secret, got)
		}
	}
	if !strings.Contains(got, "request failed: POST https://rpc.example.com:8899") {
		t.Fatalf("sanitized diagnostic lost useful context: %q", got)
	}
	if got := SanitizeErrorForDisplay(nil); got != "" {
		t.Fatalf("nil error sanitized to %q", got)
	}
	wrapped := WrapErrorForDisplay(err)
	if !errors.Is(wrapped, err) {
		t.Fatal("display-safe wrapper lost the original error chain")
	}
	if got := wrapped.Error(); got != SanitizeErrorForDisplay(err) {
		t.Fatalf("display-safe error = %q, want %q", got, SanitizeErrorForDisplay(err))
	}
	if WrapErrorForDisplay(nil) != nil {
		t.Fatal("nil error wrapper is non-nil")
	}
}

func liveBlockClient(t *testing.T) *RpcClient {
	t.Helper()
	url := os.Getenv("MITHRIL_TEST_MAINNET_RPC_URL")
	if url == "" {
		t.Skip("set MITHRIL_TEST_MAINNET_RPC_URL to a mainnet archive RPC to run live block tests")
	}
	return NewRpcClient(url)
}

func checkLiveBlock(t *testing.T, block *rpc.GetBlockResult, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("fetch block: %s", SanitizeErrorForDisplay(err))
	}
	if block == nil {
		t.Fatal("RPC returned no block")
	}
	for i, tx := range block.Transactions {
		parsed, err := tx.GetTransaction()
		if err != nil {
			t.Fatalf("decode transaction %d: %v", i, err)
		}
		if err := parsed.VerifySignatures(); err != nil {
			t.Fatalf("verify transaction %d: %v", i, err)
		}
	}
	t.Logf("verified %d transactions", len(block.Transactions))
}

func TestBlockFetch_Confirmed(t *testing.T) {
	block, err := liveBlockClient(t).GetBlockConfirmed(1234)
	checkLiveBlock(t, block, err)
}

func TestBlockFetch_Finalized(t *testing.T) {
	block, err := liveBlockClient(t).GetBlockFinalized(1234)
	checkLiveBlock(t, block, err)
}

func TestBlockFetch_LatestConfirmed(t *testing.T) {
	block, err := liveBlockClient(t).GetLatestBlockConfirmed()
	checkLiveBlock(t, block, err)
}

func TestBlockFetch_LatestFinalized(t *testing.T) {
	block, err := liveBlockClient(t).GetLatestBlockFinalized()
	checkLiveBlock(t, block, err)
}
