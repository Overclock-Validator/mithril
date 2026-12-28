package jito

import (
	"context"
	"encoding/binary"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/blockprod"
	"github.com/Overclock-Validator/mithril/pkg/costmodel"
	"github.com/Overclock-Validator/mithril/pkg/harmonic"
	blockenginepb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/blockengine"
	bundlepb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/bundle"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A bundle goes from the Block Engine to the block, but only once the tips of
// the slot go to this validator. The test bank has no tip programs deployed,
// so a crank that has to change something cannot land.
func TestServiceRunsBundlesOnceTheTipsAreRouted(t *testing.T) {
	mock, dial := newMockBlockEngine(t)
	tips := harmonic.TipConfig{
		TipPaymentProgram:      newAccount(t),
		TipDistributionProgram: newAccount(t),
		VoteAccount:            newAccount(t),
		Identity:               testHolder(t),
	}
	s, err := NewService(Config{BlockEngine: harmonic.Endpoint{Target: "bufnet"}, Tips: tips, TPU: &recordingSink{}, Dialer: dial})
	require.NoError(t, err)
	crank, err := harmonic.NewTipCrank(tips)
	require.NoError(t, err)

	env := newEnv(t, costmodel.Limits{})
	from, to := fundedKey(t, env), newAccount(t)
	tda, _, err := crank.TipDistributionAccount(env.Bank.Epoch())
	require.NoError(t, err)
	routeTips := func(receiver solana.PublicKey) {
		// The tip payment program's Config: discriminator, tip receiver, block
		// builder, commission and bumps, as the mock's fee info has them.
		data := []byte{0x9b, 0x0c, 0xaa, 0xe0, 0x1e, 0xfa, 0xcc, 0x82}
		data = append(data, receiver[:]...)
		data = append(data, solana.PublicKey{5}.Bytes()...)
		data = append(binary.LittleEndian.AppendUint64(data, 5), make([]byte, 9)...)
		require.NoError(t, env.SlotCtx.SetAccount(crank.TipPaymentConfigAddress(), &accounts.Account{Lamports: 1, Owner: tips.TipPaymentProgram, Data: data}))
	}
	require.NoError(t, env.SlotCtx.SetAccount(tda, &accounts.Account{Lamports: 1, Owner: tips.TipDistributionProgram}))
	routeTips(newAccount(t))

	ctx, cancel := context.WithCancel(context.Background())
	go s.blockEngine.Run(ctx)
	t.Cleanup(cancel)
	mock.bundles <- &blockenginepb.SubscribeBundlesResponse{Bundles: []*bundlepb.BundleUuid{wireBundle(t, pay(t, from, to, 1_000_000))}}
	require.Eventually(t, func() bool { return queued(s.stage) == 1 }, 3*time.Second, time.Millisecond)

	hooks := s.Hooks()
	hooks.SlotStarted(blockprod.LeaderSlotInfo{Slot: env.Bank.Slot(), Bank: env.Bank})
	assert.True(t, env.Bank.TPUAllowed(), "the TPU does not wait for the crank")
	run(s.stage)
	assert.Empty(t, env.Bank.ForgedTransactions(), "the tips go to another validator")

	hooks.SlotEnding(env.Bank.Slot())
	routeTips(tda)
	run(s.stage)
	assert.Equal(t, 1, queued(s.stage), "nothing runs between slots")
	hooks.SlotStarted(blockprod.LeaderSlotInfo{Slot: env.Bank.Slot(), Bank: env.Bank})
	run(s.stage)
	assert.Equal(t, uint64(1_000_000), balance(env, to))
}
