package accountsdb

import (
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestScanAccountsByPubkeysNoCacheMatchesGetAccountAndSkipsCommonCache(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "largest_file_id"), make([]byte, 8), 0o644))
	db, err := OpenDb(dir)
	require.NoError(t, err)
	db.InitCaches()
	t.Cleanup(db.CloseDb)

	const total = 1200 // exercises both iterator path (>= 512) and multiple groups
	var delta []*accounts.Account
	var queryKeys []solana.PublicKey
	expectedLive := make(map[solana.PublicKey]uint64)

	for i := range total {
		var pk solana.PublicKey
		pk[0] = byte(i >> 8)
		binary.LittleEndian.PutUint64(pk[1:9], uint64(i))
		queryKeys = append(queryKeys, pk)

		switch {
		case i%10 == 0:
			// Missing account (not written)
			continue
		case i%10 == 1:
			// Non-stake owner
			delta = append(delta, &accounts.Account{
				Key:      pk,
				Owner:    addresses.SystemProgramAddr,
				Lamports: 1000,
				Data:     make([]byte, 200),
			})
		case i%10 == 2:
			// Zero lamports stake owner (closed)
			delta = append(delta, &accounts.Account{
				Key:      pk,
				Owner:    addresses.StakeProgramAddr,
				Lamports: 0,
				Data:     make([]byte, 200),
			})
		case i%10 == 3:
			// Oversized (>200B) stake-owned account to test payload fallback read
			data := make([]byte, 512)
			binary.LittleEndian.PutUint64(data[500:508], uint64(i))
			delta = append(delta, &accounts.Account{
				Key:      pk,
				Owner:    addresses.StakeProgramAddr,
				Lamports: uint64(5000 + i),
				Data:     data,
			})
			expectedLive[pk] = uint64(5000 + i)
		default:
			data := make([]byte, 200)
			binary.LittleEndian.PutUint64(data[156:164], uint64(1000+i))
			delta = append(delta, &accounts.Account{
				Key:      pk,
				Owner:    addresses.StakeProgramAddr,
				Lamports: uint64(1000 + i),
				Data:     data,
			})
			expectedLive[pk] = uint64(1000 + i)
		}
	}

	_, err = db.CommitBatch([]accounts.SlotDelta{{Slot: 10, Delta: delta}}, 10, map[uint64][32]byte{10: {1}}, []byte(`{}`))
	require.NoError(t, err)

	// Verify CommonAcctsCache stays empty (no cache pollution during bulk scan).
	db.CommonAcctsCache.Clear()

	var mu sync.Mutex
	got := make(map[solana.PublicKey]uint64, len(expectedLive))
	stakeOwner := solana.PublicKey(addresses.StakeProgramAddr)
	stats, err := db.ScanAccountsByPubkeysNoCache(context.Background(), queryKeys, &stakeOwner,
		func(pk, owner solana.PublicKey, lamports uint64, data []byte, fileID, offset uint64) {
			require.Equal(t, stakeOwner, owner)
			require.NotZero(t, lamports)
			if len(data) == 512 {
				require.NotZero(t, binary.LittleEndian.Uint64(data[500:508]))
			}
			mu.Lock()
			got[pk] = lamports
			mu.Unlock()
		})
	require.NoError(t, err)
	require.Equal(t, expectedLive, got)
	require.Equal(t, int64(len(expectedLive)), stats.FoundAccounts)
	require.Equal(t, int64(total/10), stats.MissingKeys)

	for pk := range expectedLive {
		require.False(t, db.CommonAcctsCache.Has(pk), "bulk scan must not pollute CommonAcctsCache")
	}
}
