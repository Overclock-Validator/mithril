package sealevel

import (
	"fmt"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestInstructionErrorLogMessage(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{InstrErrCustomCode{Code: 1}, "custom program error: 0x1"},
		{fmt.Errorf("wrapped: %w", InstrErrCustomCode{Code: 0x1771}), "custom program error: 0x1771"},
		{InstrErrInsufficientFunds, "insufficient funds for instruction"},
		{InstrErrComputationalBudgetExceeded, "Computational budget exceeded"},
	} {
		if got := instructionErrorLogMessage(tc.err); got != tc.want {
			t.Fatalf("%v: got %q, want %q", tc.err, got, tc.want)
		}
	}
}

// The return line names the program that just ran, whoever set the data, and
// is written whenever return data is set.
func TestLogReturnNamesTheExecutingProgram(t *testing.T) {
	recorder := &LogRecorder{}
	txCtx := &TransactionCtx{}
	txCtx.SetReturnData(solana.PublicKey{9}, []byte{1, 2, 3})
	execCtx := &ExecutionCtx{Log: recorder, TransactionContext: txCtx}
	execCtx.logReturn(solana.PublicKey{7})
	require.Equal(t, []string{"Program return: " + solana.PublicKey{7}.String() + " AQID"}, recorder.Logs)

	recorder.Logs = nil
	txCtx.SetReturnData(solana.PublicKey{9}, nil)
	execCtx.logReturn(solana.PublicKey{7})
	require.Empty(t, recorder.Logs)
}

// A native program's diagnostic line is written only when logs are recorded.
func TestLogMessageRespectsSkipStableLogs(t *testing.T) {
	recorder := &LogRecorder{}
	execCtx := &ExecutionCtx{Log: recorder}
	execCtx.logMessage("Transfer: insufficient lamports 1, need 2")
	require.Equal(t, []string{"Transfer: insufficient lamports 1, need 2"}, recorder.Logs)
	execCtx.SkipStableLogs = true
	execCtx.logMessage("dropped")
	require.Len(t, recorder.Logs, 1)
}

func TestSystemAddressDebugFormat(t *testing.T) {
	address := solana.MustPublicKeyFromBase58("E6i11Nk3NH5kKHkNd8KjZADFePt2yRC9H2AB1oggwAsb")
	// The line a mainnet transaction logged, as a provider returned it.
	require.Equal(t, "Allocate: account Address { address: E6i11Nk3NH5kKHkNd8KjZADFePt2yRC9H2AB1oggwAsb, base: None } already in use",
		"Allocate: account "+systemAddressDebug(address, nil)+" already in use")
	base := solana.MustPublicKeyFromBase58("G7VpvmkFEbssNFGPJmCWwtEGvhDUCG1FtqEn4jqYUFV2")
	require.Equal(t, "Address { address: E6i11Nk3NH5kKHkNd8KjZADFePt2yRC9H2AB1oggwAsb, base: Some(G7VpvmkFEbssNFGPJmCWwtEGvhDUCG1FtqEn4jqYUFV2) }",
		systemAddressDebug(address, []solana.PublicKey{base}))
}
