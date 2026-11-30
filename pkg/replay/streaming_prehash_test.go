package replay

import (
	"crypto/sha256"
	"encoding/binary"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/bankhash"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestStreamingPrehashExactBankHashParity(t *testing.T) {
	// Exercise: modified once in group 1, modified again in group 2, modified
	// again AFTER streaming (must invalidate prehash), created (0 -> >0),
	// deleted (>0 -> 0), unchanged (same content), and untouched parent.
	makeKey := func(i int) solana.PublicKey {
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], uint64(i+1))
		h := sha256.Sum256(buf[:])
		return solana.PublicKeyFromBytes(h[:])
	}

	buildEnv := func() (*sealevel.SlotCtx, *accounts.OverlayAccounts, []solana.PublicKey) {
		parent := accounts.NewMemAccounts()
		keys := make([]solana.PublicKey, 120)
		for i := range keys {
			k := makeKey(i)
			keys[i] = k
			pk := [32]byte(k)
			lamp := uint64(10_000 + i)
			if i >= 80 && i < 95 {
				lamp = 0 // newly created
			}
			data := make([]byte, 128+(i%7)*64)
			binary.LittleEndian.PutUint64(data, uint64(i))
			_ = parent.SetAccount(&pk, &accounts.Account{
				Key:      k,
				Lamports: lamp,
				Data:     data,
				Owner:    makeKey(9000 + (i % 5)),
			})
		}
		overlay := accounts.NewOverlayAccounts(parent)
		f := features.NewFeaturesDefault()
		f.EnableFeature(features.AccountsLtHash, 0)
		f.EnableFeature(features.RemoveAccountsDeltaHash, 0)
		slotCtx := &sealevel.SlotCtx{
			Slot:          500,
			Accounts:      overlay,
			ParentAccts:   parent,
			ModifiedAccts: make(map[solana.PublicKey]bool),
			WritableAccts: make(map[solana.PublicKey]bool),
			Features:      f,
			AcctsLtHash:   &lthash.LtHash{},
		}
		return slotCtx, overlay, keys
	}

	applyMutations := func(slotCtx *sealevel.SlotCtx, overlay *accounts.OverlayAccounts, keys []solana.PublicKey, pre *streamingPrehash) {
		write := func(i int, lamp uint64, byte0 byte) {
			k := keys[i]
			pk := [32]byte(k)
			cur, _ := overlay.GetAccount(&pk)
			next := cur.Clone()
			next.Lamports = lamp
			if len(next.Data) > 0 {
				next.Data[0] = byte0
			}
			_ = overlay.SetAccount(&pk, next)
			slotCtx.ModifiedAccts[k] = true
		}
		// Group 1: keys 0..59 (includes 0..19 that will be rewritten in group 2, 20..39 untouched after, 40..59 rewritten post-stream)
		for i := 0; i < 60; i++ {
			write(i, 20_000+uint64(i), 0xA1)
		}
		pre.onGroupComplete()

		// Group 2: rewrite 0..19, create 80..94, delete 95..104, write unchanged 105..114
		for i := 0; i < 20; i++ {
			write(i, 30_000+uint64(i), 0xB2)
		}
		for i := 80; i < 95; i++ {
			write(i, 50_000+uint64(i), 0xC3)
		}
		for i := 95; i < 105; i++ {
			write(i, 0, 0x00)
		}
		for i := 105; i < 115; i++ {
			k := keys[i]
			pk := [32]byte(k)
			cur, _ := overlay.GetAccount(&pk)
			_ = overlay.SetAccount(&pk, cur.Clone())
			slotCtx.ModifiedAccts[k] = true
		}
		pre.onGroupComplete()

		// Post-Full suffix: rewrite 40..59 and touch 60..79 (never prehashed!)
		for i := 40; i < 60; i++ {
			write(i, 99_000+uint64(i), 0xFF)
		}
		for i := 60; i < 80; i++ {
			write(i, 77_000+uint64(i), 0xEE)
		}
	}

	// Reference (no prehash)
	refCtx, refOv, refKeys := buildEnv()
	applyMutations(refCtx, refOv, refKeys, nil)
	refM := appendModifiedAccountCopiesWithVotes(nil, refCtx, nil)
	refHash := bankhash.CalculateBankHash(refCtx, nil, refM, [32]byte{1}, 123, [32]byte{2})

	// Prehashed
	preCtx, preOv, preKeys := buildEnv()
	pre := newStreamingPrehash(preCtx)
	applyMutations(preCtx, preOv, preKeys, pre)
	preM, matched := appendModifiedAccountCopiesWithPrehash(nil, preCtx, nil, pre)
	preCtx.PrehashedLtDeltas = pre.populateDeltas(matched, nil)
	// Expect 0..39 (40) + 80..114 (35) = 75 prehashed hits; 40..79 (40) must miss!
	require.Equal(t, 75, len(preCtx.PrehashedLtDeltas))
	preHash := bankhash.CalculateBankHash(preCtx, nil, preM, [32]byte{1}, 123, [32]byte{2})
	pre.discard()

	require.Equal(t, refHash, preHash)
	require.True(t, refCtx.AcctsLtHash.Equals(preCtx.AcctsLtHash))
}
