package rpcserver

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"

	"github.com/mr-tron/base58"
	"github.com/stretchr/testify/require"
)

func transactionOptionsServer(t *testing.T) *RpcServer {
	t.Helper()
	oldSlot := global.Slot()
	oldRecent := sealevel.SysvarCache.RecentBlockHashes.Sysvar
	t.Cleanup(func() {
		global.SetSlot(oldSlot)
		sealevel.SysvarCache.RecentBlockHashes.Sysvar = oldRecent
	})
	global.SetSlot(150)
	empty := sealevel.SysvarRecentBlockhashes{}
	sealevel.SysvarCache.RecentBlockHashes.Sysvar = &empty
	server := &RpcServer{}
	server.SetSlotCtx(&sealevel.SlotCtx{
		Slot: 150, Features: features.NewFeaturesDefault(), Accounts: accounts.NewMemAccounts(),
		FeeRateGovernor: &sealevel.FeeRateGovernor{},
	})
	return server
}

func TestTransactionOptionsExactMinimum(t *testing.T) {
	s := transactionOptionsServer(t)
	s.slotCtx.Slot = 1 << 53
	_, wire := testLegacyTransaction(t)
	params := mustRawParams(t, []any{base58.Encode(wire), map[string]any{"minContextSlot": uint64(1<<53) + 1}})
	_, sendErr := s.SendTransaction(t.Context(), params)
	_, simulateErr := s.SimulateTransaction(t.Context(), params)
	for _, err := range []error{sendErr, simulateErr} {
		var minimum *MinContextSlotNotReachedError
		require.ErrorAs(t, err, &minimum)
		require.Equal(t, uint64(1<<53), minimum.ContextSlot)
	}
}
