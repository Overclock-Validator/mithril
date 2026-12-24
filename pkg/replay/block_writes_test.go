package replay

import (
	"math/rand"
	"testing"
	"testing/synctest"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/history"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestStopPrefixBuilder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := new(CheckpointQuerier)
		require.NoError(t, q.takeTurn(t.Context()))
		defer q.endTurn()
		q.wantWrites(1, true)
		synctest.Wait() // The builder is blocked on the only execution turn.
		q.wantWrites(2, true)
		done := q.StopPrefixBuilder()
		require.NotNil(t, done)
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("builder did not stop while waiting for a turn")
		}
		q.wantWrites(3, true)
		require.Nil(t, q.StopPrefixBuilder(), "a late request restarted the builder")
		require.Empty(t, q.prefixLogs.refused)
	})
}

func TestKeptWritesExpireOnReplacement(t *testing.T) {
	db, store := openFoldedHistory(t)
	q := &CheckpointQuerier{DB: db}
	w := &blockWrites{slot: 10, blockhash: [32]byte{1}}
	q.prefixLogs.keep(w, q.prefixLogBytes())
	bank := history.SlotBank{Slot: w.slot, Blockhash: w.blockhash}
	appendBank := func() {
		require.NoError(t, store.AppendKeys(10, 10, nil, &history.BankData{Slots: []history.SlotBank{bank}}))
	}
	appendBank()
	require.Same(t, w, q.keptWrites(w.slot))
	require.NoError(t, store.TruncateFrom(w.slot))
	bank.Blockhash[0]++
	appendBank()
	require.Nil(t, q.keptWrites(w.slot))
	require.Empty(t, q.prefixLogs.logs)
}

func writesTestAccount(key solana.PublicKey, lamports uint64, data ...byte) *accounts.Account {
	return &accounts.Account{Key: key, Lamports: lamports, Data: data}
}

// The state of an account at a position in a block is what the last earlier
// transaction that could write it left, and the parent's when there is none.
func TestBlockWritesAnswerAnyPosition(t *testing.T) {
	pool, vault, closed, untouched := solana.PublicKey{1}, solana.PublicKey{2}, solana.PublicKey{3}, solana.PublicKey{4}
	w := indexWrites(50, 49, [32]byte{9}, [][]accountAfter{
		{{key: pool, acct: writesTestAccount(pool, 10, 1)}}, // 0
		{}, // 1 wrote nothing
		{{key: pool, acct: writesTestAccount(pool, 10, 1)}, {key: vault, acct: writesTestAccount(vault, 5)}},   // 2 names pool, leaves it as it was
		{{key: pool, acct: writesTestAccount(pool, 12, 2)}, {key: closed, acct: writesTestAccount(closed, 7)}}, // 3
		{{key: closed}}, // 4 closes the account
		{{key: closed, acct: writesTestAccount(closed, 3)}}, // 5 opens it again
	})
	require.Equal(t, 6, w.transactions)
	// Pool: one version from 0, none from 2 (unchanged), one from 3.
	require.Len(t, w.byKey[pool], 2)
	require.Equal(t, 6, w.versions)

	at := func(position int, key solana.PublicKey) (uint64, bool, bool) {
		acct, written := w.at(position, key)
		if acct == nil {
			return 0, false, written
		}
		return acct.Lamports, true, written
	}
	check := func(position int, key solana.PublicKey, lamports uint64, exists, written bool) {
		t.Helper()
		gotLamports, gotExists, gotWritten := at(position, key)
		require.Equal(t, written, gotWritten, "written at %d", position)
		require.Equal(t, exists, gotExists, "exists at %d", position)
		require.Equal(t, lamports, gotLamports, "lamports at %d", position)
	}
	// At the block's start nothing has run.
	check(0, pool, 0, false, false)
	// After transaction 0, and until 3 has run, the pool is as 0 left it.
	check(1, pool, 10, true, true)
	check(3, pool, 10, true, true)
	check(4, pool, 12, true, true)
	check(6, pool, 12, true, true)
	// The vault is the parent's until transaction 2 has run.
	check(2, vault, 0, false, false)
	check(3, vault, 5, true, true)
	// Opened by 3, closed by 4, opened again by 5.
	check(3, closed, 0, false, false)
	check(4, closed, 7, true, true)
	check(5, closed, 0, false, true)
	check(6, closed, 3, true, true)
	// An account no transaction could write is always the parent's.
	check(6, untouched, 0, false, false)
}

// A capture stops copying once a block is over its share, and the capture is
// then void.
func TestWriteCaptureStopsAtItsLimit(t *testing.T) {
	capture := &writeCapture{limit: 2*prefixAccountOverhead + 100}
	require.LessOrEqual(t, capture.used.Add(prefixAccountOverhead+60), capture.limit)
	require.False(t, capture.over.Load())
	// take charges before it copies; the same arithmetic here.
	if capture.used.Add(prefixAccountOverhead+60) > capture.limit {
		capture.over.Store(true)
	}
	require.True(t, capture.over.Load())
	require.Nil(t, capture.take(nil, nil, nil), "nothing is read once the capture is void")
}

// Kept blocks are bounded in total, least recently used first out, and a
// block larger than the total is not kept at all.
func TestPrefixLogsKeepTheMostRecentlyUsedBlocks(t *testing.T) {
	logs := &prefixLogs{}
	block := func(slot uint64, bytes uint64) *blockWrites { return &blockWrites{slot: slot, bytes: bytes} }
	logs.keep(block(1, 40), 100)
	logs.keep(block(2, 40), 100)
	require.Equal(t, []uint64{1, 2}, logs.order)
	require.Equal(t, uint64(80), logs.bytes)

	// A third does not fit beside both: the oldest goes.
	logs.keep(block(3, 40), 100)
	require.Equal(t, []uint64{2, 3}, logs.order)
	require.Nil(t, logs.logs[1])
	require.Equal(t, uint64(80), logs.bytes)

	// Keeping a block again replaces it, without counting it twice.
	logs.keep(block(2, 50), 100)
	require.Equal(t, []uint64{3, 2}, logs.order)
	require.Equal(t, uint64(90), logs.bytes)

	// One larger than everything allowed is not kept, and nothing is
	// dropped for it.
	logs.keep(block(4, 101), 100)
	require.Nil(t, logs.logs[4])
	require.Equal(t, []uint64{3, 2}, logs.order)

	logs.drop(3)
	require.Equal(t, []uint64{2}, logs.order)
	require.Equal(t, uint64(50), logs.bytes)
	logs.drop(3)
	require.Equal(t, uint64(50), logs.bytes)
}

// A large account that many transactions each change a little is kept as
// differences, and reads back at every position exactly as it was left.
func TestBlockWritesKeepLargeAccountsAsDifferences(t *testing.T) {
	book, small := solana.PublicKey{1}, solana.PublicKey{2}
	random := rand.New(rand.NewSource(3))
	data := make([]byte, 40_000)
	random.Read(data)
	var perTransaction [][]accountAfter
	var want [][]byte // the book's data after each transaction
	lamports := uint64(1000)
	for i := 0; i < 70; i++ {
		switch {
		case i == 20:
			// Rewritten wholesale: not worth a difference.
			random.Read(data)
		case i == 33:
			// Resized: a difference needs the same length.
			data = append(data, 1, 2, 3)
		case i == 50:
			// Only the balance moves: a difference with no patches.
			lamports++
		default:
			for n := 0; n < 1+random.Intn(4); n++ {
				at := random.Intn(len(data) - 40)
				random.Read(data[at : at+1+random.Intn(40)])
			}
		}
		next := append([]byte(nil), data...)
		want = append(want, next)
		left := []accountAfter{{key: book, acct: &accounts.Account{Key: book, Lamports: lamports, Data: append([]byte(nil), next...)}}}
		if i%7 == 0 {
			left = append(left, accountAfter{key: small, acct: writesTestAccount(small, uint64(i+1), byte(i))})
		}
		perTransaction = append(perTransaction, left)
	}
	w := indexWrites(50, 49, [32]byte{9}, perTransaction)
	require.Len(t, w.byKey[book], 70)
	require.Greater(t, w.deltas, 55, "most versions are differences")
	whole, run := 0, 0
	for _, version := range w.byKey[book] {
		if version.delta {
			run++
			require.Nil(t, version.acct.Data)
			require.Less(t, run, prefixFullEvery, "a whole version at least every prefixFullEvery")
		} else {
			whole, run = whole+1, 0
		}
	}
	require.GreaterOrEqual(t, whole, 70/prefixFullEvery)
	require.Less(t, w.bytes, uint64(70*40_000/5), "far smaller than seventy whole copies")
	for _, version := range w.byKey[small] {
		require.False(t, version.delta, "a small account is kept whole")
	}

	_, written := w.at(0, book)
	require.False(t, written)
	for position := 1; position <= 70; position++ {
		acct, written := w.at(position, book)
		require.True(t, written)
		require.Equal(t, want[position-1], acct.Data, "data after %d transactions", position)
		require.Equal(t, book, acct.Key)
		if position > 50 {
			require.Equal(t, uint64(1001), acct.Lamports)
		} else {
			require.Equal(t, uint64(1000), acct.Lamports)
		}
	}
	// A read does not change what is kept: the same answer twice.
	first, _ := w.at(40, book)
	first.Data[0] ^= 0xff
	again, _ := w.at(40, book)
	require.Equal(t, want[39], again.Data)
}

func TestDiffDataPatchesTurnOneVersionIntoTheNext(t *testing.T) {
	random := rand.New(rand.NewSource(5))
	for round := 0; round < 200; round++ {
		prev := make([]byte, 1+random.Intn(3000))
		random.Read(prev)
		cur := append([]byte(nil), prev...)
		for n := random.Intn(6); n > 0; n-- {
			at := random.Intn(len(cur))
			cur[at] ^= byte(1 + random.Intn(255))
			if at+1 < len(cur) && random.Intn(2) == 0 {
				cur[len(cur)-1] ^= 0x55
			}
		}
		patches, _ := diffData(prev, cur)
		got := append([]byte(nil), prev...)
		for _, patch := range patches {
			copy(got[patch.off:], patch.bytes)
		}
		require.Equal(t, cur, got)
	}
	patches, cost := diffData([]byte{1, 2, 3}, []byte{1, 2, 3})
	require.Empty(t, patches)
	require.Zero(t, cost)
}
