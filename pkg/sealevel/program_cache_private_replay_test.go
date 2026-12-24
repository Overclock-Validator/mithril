package sealevel

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// A private replay (an RPC query re-running a past block) may fill an empty
// slot of the shared program cache but must not replace an entry: the node's
// own replay would have to compile its version of the program again.
func TestPrivateReplayNeverReplacesProgramCacheEntry(t *testing.T) {
	cache := accountsdb.NewWeightedCache[solana.PublicKey, *accountsdb.ProgramCacheEntry](64, func(solana.PublicKey, *accountsdb.ProgramCacheEntry) uint32 { return 1 })
	db := &accountsdb.AccountsDb{ProgramCache: cache}
	program, other := solana.PublicKey{1}, solana.PublicKey{2}
	current := &accountsdb.ProgramCacheEntry{DeploymentSlot: 200}
	older := &accountsdb.ProgramCacheEntry{DeploymentSlot: 100}

	node := &ExecutionCtx{SlotCtx: &SlotCtx{AccountsDb: db}}
	query := &ExecutionCtx{SlotCtx: &SlotCtx{AccountsDb: db, PrivateReplay: true}}

	addProgramToCache(node, program, current)
	addProgramToCache(query, program, older)
	got, ok := db.MaybeGetProgramFromCache(program)
	require.True(t, ok)
	require.Same(t, current, got, "the query replaced the node's entry")

	// An empty slot is filled, so a query does not compile the same program
	// for every transaction that calls it.
	addProgramToCache(query, other, older)
	got, ok = db.MaybeGetProgramFromCache(other)
	require.True(t, ok)
	require.Same(t, older, got)

	// The node's own replay still replaces entries.
	addProgramToCache(node, other, current)
	got, _ = db.MaybeGetProgramFromCache(other)
	require.Same(t, current, got)
}

// Closing a program in a private replay leaves the shared cache alone; the
// node's own replay still removes the entry, and a speculative run does not.
func TestPrivateReplayNeverRemovesProgramCacheEntry(t *testing.T) {
	cache := accountsdb.NewWeightedCache[solana.PublicKey, *accountsdb.ProgramCacheEntry](64, func(solana.PublicKey, *accountsdb.ProgramCacheEntry) uint32 { return 1 })
	db := &accountsdb.AccountsDb{ProgramCache: cache}
	program := solana.PublicKey{1}
	node := &ExecutionCtx{SlotCtx: &SlotCtx{AccountsDb: db}}
	addProgramToCache(node, program, &accountsdb.ProgramCacheEntry{DeploymentSlot: 200})

	removeProgramFromCache(&ExecutionCtx{SlotCtx: &SlotCtx{AccountsDb: db, PrivateReplay: true}}, program)
	_, ok := db.MaybeGetProgramFromCache(program)
	require.True(t, ok, "a query removed the node's entry")
	removeProgramFromCache(&ExecutionCtx{SlotCtx: &SlotCtx{AccountsDb: db}, Speculative: true}, program)
	_, ok = db.MaybeGetProgramFromCache(program)
	require.True(t, ok)
	removeProgramFromCache(&ExecutionCtx{}, program) // no bank: nothing to do

	removeProgramFromCache(node, program)
	_, ok = db.MaybeGetProgramFromCache(program)
	require.False(t, ok)
}
