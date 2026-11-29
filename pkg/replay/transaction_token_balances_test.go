package replay

import (
	"encoding/binary"
	"math"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func tokenCaptureMint(key, program solana.PublicKey, decimals byte, size int) *accounts.Account {
	account := &accounts.Account{Key: key, Owner: program, Lamports: 1, Data: make([]byte, size)}
	account.Data[44], account.Data[45] = decimals, 1
	if size > 165 {
		account.Data[165] = 1
	}
	return account
}

func tokenCaptureAccount(key, mint, program solana.PublicKey, amount uint64, size int) *accounts.Account {
	account := &accounts.Account{Key: key, Owner: program, Lamports: 1, Data: make([]byte, size)}
	copy(account.Data[:32], mint[:])
	account.Data[32] = 99
	binary.LittleEndian.PutUint64(account.Data[64:72], amount)
	account.Data[108] = 1
	if size > 165 {
		account.Data[165] = 2
	}
	return account
}

func tokenCaptureContext(t *testing.T, initial ...*accounts.Account) *sealevel.SlotCtx {
	t.Helper()
	ctx := &sealevel.SlotCtx{
		Accounts: accounts.NewMemAccounts(),
		UnrootedRead: metadataAccountReader(func(uint64, solana.PublicKey) (*accounts.Account, error) {
			return nil, accountsdb.ErrNoAccount
		}),
	}
	for _, account := range initial {
		require.NoError(t, ctx.SetAccount(account.Key, account))
	}
	return ctx
}

// These transactions test the capture contract; they are not executed programs.
func tokenCaptureTransaction(keys ...solana.PublicKey) *solana.Transaction {
	keys = append(keys, solana.TokenProgramID)
	return &solana.Transaction{
		Signatures: []solana.Signature{{}},
		Message: solana.Message{
			Header:       solana.MessageHeader{NumRequiredSignatures: 1, NumReadonlyUnsignedAccounts: 1},
			AccountKeys:  keys,
			Instructions: []solana.CompiledInstruction{{ProgramIDIndex: uint16(len(keys) - 1), Accounts: []uint16{0}}},
		},
	}
}

func TestTransactionTokenOrderedExternalMint(t *testing.T) {
	payerA, payerB, key, mintKey := solana.PublicKey{1}, solana.PublicKey{2}, solana.PublicKey{3}, solana.PublicKey{4}
	mint := tokenCaptureMint(mintKey, solana.TokenProgramID, 6, 82)
	account := tokenCaptureAccount(key, mintKey, solana.TokenProgramID, math.MaxUint64, 165)
	ctx := tokenCaptureContext(t, mint, account)
	transfer := tokenCaptureTransaction(payerA, key) // The mint is deliberately absent.
	changeMint := tokenCaptureTransaction(payerB, mintKey)
	group, err := prepareTransactionTokenGroup(ctx, []*solana.Transaction{transfer, changeMint})
	require.NoError(t, err)
	preTransfer, err := captureTransactionTokenSnapshot(ctx, transfer)
	require.NoError(t, err)
	preMint, err := captureTransactionTokenSnapshot(ctx, changeMint)
	require.NoError(t, err)
	// The later-index mint writer completes first, as the declared keys permit.
	require.NoError(t, ctx.SetAccount(mintKey, tokenCaptureMint(mintKey, solana.TokenProgramID, 9, 82)))
	postMint, err := captureTransactionTokenSnapshot(ctx, changeMint)
	require.NoError(t, err)
	require.NoError(t, ctx.SetAccount(key, tokenCaptureAccount(key, mintKey, solana.TokenProgramID, 7, 165)))
	postTransfer, err := captureTransactionTokenSnapshot(ctx, transfer)
	require.NoError(t, err)
	before, after, err := group.resolve(preTransfer, postTransfer)
	require.NoError(t, err)
	require.Equal(t, uint8(6), before[0].Decimals)
	require.Equal(t, uint8(6), after[0].Decimals, "live group-final mint must not leak into earlier tx")
	require.Equal(t, uint64(math.MaxUint64), before[0].Amount)
	require.Equal(t, uint64(7), after[0].Amount)
	_, _, err = group.resolve(preMint, postMint)
	require.NoError(t, err)
	require.Equal(t, uint8(9), group.mints[mintKey].Decimals)
	_, _, err = group.resolve(preMint, postMint)
	require.ErrorContains(t, err, "out of order")
}
