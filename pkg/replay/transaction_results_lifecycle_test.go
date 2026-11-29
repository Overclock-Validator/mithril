package replay

import (
	"encoding/base64"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

type resultPublicationProbe struct {
	pending      bool
	root         uint64
	onGate       func(bool)
	onRoot       func(uint64)
	onInvalidate func()
	invalidated  bool
}

func (*resultPublicationProbe) SetSlotCtx(*sealevel.SlotCtx) {}
func (p *resultPublicationProbe) InvalidateHealth() {
	if p.onInvalidate != nil {
		p.onInvalidate()
	}
	p.invalidated = true
}
func (p *resultPublicationProbe) SetHistoryRecoveryPending(pending bool) {
	if p.onGate != nil {
		p.onGate(pending)
	}
	p.pending = pending
}
func (p *resultPublicationProbe) PublishRootedBankState(slot, _ uint64, _ *uint64) {
	if p.onRoot != nil {
		p.onRoot(slot)
	}
	p.root = slot
}

func resultLifecycleContext(slot uint64) *state.ResumeContext {
	hash := solana.Hash{byte(slot)}
	return &state.ResumeContext{Slot: slot, Bankhash: hash.String(), Blockhash: hash.String(),
		AcctsLtHash:       base64.StdEncoding.EncodeToString(make([]byte, 2048)),
		RecentBlockhashes: []state.BlockhashEntry{{Blockhash: hash.String()}}, EvictedBlockhash: solana.Hash{99}.String()}
}

func resultLifecycleBank(slot, parent uint64, complete bool) txstatus.ResultBank {
	return txstatus.ResultBank{ID: txstatus.ResultBankID{Slot: slot, Blockhash: solana.Hash{byte(slot)}},
		Parent: txstatus.ResultBankID{Slot: parent, Blockhash: solana.Hash{byte(parent)}}, Complete: complete,
		Results: []txstatus.SignatureResult{{Signature: solana.Signature{byte(slot)}}}}
}

func TestTransactionResultsLifecycleTailUnwind(t *testing.T) {
	resetVoteStakeDirty()
	t.Cleanup(resetVoteStakeDirty)
	for _, mode := range []string{"success", "missing sysvars", "cache unavailable", "disabled"} {
		t.Run(mode, func(t *testing.T) {
			session, cache := resultSessionFor(t, &b.Block{ParentSlot: 5, LastBlockhash: solana.Hash{5}})
			require.NoError(t, cache.Publish(resultLifecycleBank(7, 5, true)))
			require.NoError(t, cache.Publish(resultLifecycleBank(8, 7, true)))
			if mode == "disabled" {
				session = nil
			}
			tail := newUnrootedTail(&fakeDurable{}, &fakeCommitter{durable: accounts.NewMemAccounts()}, 512, 1, "")
			tail.Add(7, []*accounts.Account{testAccount(1, 71)}, testHashBytes(7))
			var sysvars *sealevel.BankSysvars
			if mode != "missing sysvars" {
				sysvars = testUnwindBankSysvars(t, 7, 700)
			}
			tail.SetContext(7, resultLifecycleContext(7), sysvars)
			tail.Add(8, []*accounts.Account{testAccount(1, 81)}, testHashBytes(8))
			publisher := &resultPublicationProbe{}
			publisher.onGate = func(pending bool) {
				if pending {
					account, err := tail.GetAccount(0, testKey(1))
					require.NoError(t, err)
					require.Equal(t, uint64(81), account.Lamports, "recovery gate must close before account eviction")
					view, err := cache.Lookup([]solana.Signature{{8}})
					require.NoError(t, err)
					require.True(t, view.Results[0].Found)
				}
			}
			publisher.onInvalidate = func() {
				require.Equal(t, mode != "disabled", publisher.pending)
				account, err := tail.GetAccount(0, testKey(1))
				require.NoError(t, err)
				require.Equal(t, uint64(81), account.Lamports, "health must invalidate before account eviction")
			}
			rs, _, reason := tryInLoopUnwindWithResults(&CertifiedSwitch{Slot: 8}, tail, &state.MithrilState{},
				&sealevel.SysvarEpochSchedule{SlotsPerEpoch: 432000}, 0, nil, session, publisher, publisher)
			require.True(t, publisher.invalidated)
			account, err := tail.GetAccount(0, testKey(1))
			require.NoError(t, err)
			require.Equal(t, mode != "disabled", publisher.pending, "recovery must remain gated until owner finishes")
			if mode == "missing sysvars" {
				require.Nil(t, rs)
				require.Equal(t, unwindFallbackMissingSysvars, reason)
				require.Equal(t, uint64(81), account.Lamports, "fallback must leave the tail unchanged")
				return
			}
			require.Equal(t, uint64(71), account.Lamports)
			require.NotNil(t, rs)
			require.Equal(t, [32]byte{7}, rs.LastBlockhash)
			if mode == "cache unavailable" {
				cache.Invalidate()
			}
			session.finishUnwind(publisher, rs)
			require.False(t, publisher.pending, "valid account recovery must reopen even if status failed")
			view, err := cache.Lookup([]solana.Signature{{7}, {8}})
			if mode == "cache unavailable" {
				require.ErrorIs(t, err, txstatus.ErrResultUnavailable)
			} else {
				require.NoError(t, err)
				require.True(t, view.Results[0].Found)
				require.Equal(t, mode == "disabled", view.Results[1].Found)
			}
		})
	}
}
