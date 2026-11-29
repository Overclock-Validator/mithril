package accountsdb

import (
	"bytes"
	"context"
	"encoding/binary"

	"io"
	"math"

	"testing"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestBatchDataLimitColdCacheDuplicatesAndMissing(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()
	one, two := foldAcct(1, 10, []byte{1, 2, 3, 4}), foldAcct(2, 20, []byte{5, 6, 7})
	commitTestBatch(t, db, 100, one, two)
	clear := func() { db.CommonAcctsCache.Delete(one.Key); db.CommonAcctsCache.Delete(two.Key) }
	clear()
	keys := []solana.PublicKey{two.Key, {99}, one.Key, one.Key}
	out, stats, err := db.GetAccountsBatchSharedWithDataLimit(t.Context(), 100, keys, 10)
	require.ErrorIs(t, err, ErrAccountDataLimit)
	require.Nil(t, out)
	require.LessOrEqual(t, stats.DataBytesCharged, uint64(10))
	require.Positive(t, stats.DataBytesCharged)
	require.Zero(t, stats.CommonCacheAdmissions)
	require.False(t, db.CommonAcctsCache.Has(one.Key))
	require.False(t, db.CommonAcctsCache.Has(two.Key))
	out, stats, err = db.GetAccountsBatchSharedWithDataLimit(t.Context(), 100, keys, 11)
	require.NoError(t, err)
	require.Equal(t, uint64(11), stats.DataBytesCharged)
	require.Len(t, out, 4)
	require.Equal(t, two.Data, out[0].Data)
	require.Zero(t, out[1].Lamports)
	require.Equal(t, one.Data, out[2].Data)
	require.Equal(t, out[2], out[3])
	_, cached, err := db.GetAccountsBatchSharedWithDataLimit(t.Context(), 100, keys, 11)
	require.NoError(t, err)
	require.Equal(t, uint64(3), cached.CacheHits)
	require.Equal(t, uint64(11), cached.DataBytesCharged)
	out, _, err = db.GetAccountsBatchSharedWithDataLimit(t.Context(), 100, keys, 10)
	require.ErrorIs(t, err, ErrAccountDataLimit)
	require.Nil(t, out)
	legacy, legacyStats, err := db.GetAccountsBatchSharedWithStats(t.Context(), 100, keys)
	require.NoError(t, err)
	require.Len(t, legacy, 4)
	require.Zero(t, legacyStats.DataBytesCharged)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	out, stats, err = db.GetAccountsBatchSharedWithDataLimit(ctx, 100, keys, 11)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, out)
	require.Zero(t, stats.DataBytesCharged)
}

func TestBatchDataLimitColdHeaderBeforeAllocationAndFailedCharge(t *testing.T) {
	var header [hdrLen]byte
	binary.LittleEndian.PutUint64(header[8:16], math.MaxUint64)
	var account AppendVecAccount
	budget := &accountDataBudget{limit: 4}
	err := account.unmarshalWithBudget(bytes.NewReader(header[:]), math.MaxUint64, budget)
	require.ErrorIs(t, err, ErrAccountDataLimit)
	require.Nil(t, account.Data)
	require.Zero(t, budget.charged.Load())
	binary.LittleEndian.PutUint64(header[8:16], 4)
	err = account.unmarshalWithBudget(bytes.NewReader(append(header[:], 1)), math.MaxUint64, budget)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Equal(t, uint64(4), budget.charged.Load(), "failed decode charge must survive")
	err = account.unmarshalWithBudget(bytes.NewReader(append(header[:], 1, 2, 3, 4)), math.MaxUint64, budget)
	require.ErrorIs(t, err, ErrAccountDataLimit)
	var exact AppendVecAccount
	err = exact.unmarshalWithBudget(bytes.NewReader(append(header[:], 1, 2, 3, 4)), math.MaxUint64, &accountDataBudget{limit: 4})
	require.NoError(t, err)
	require.Equal(t, []byte{1, 2, 3, 4}, exact.Data)
}
