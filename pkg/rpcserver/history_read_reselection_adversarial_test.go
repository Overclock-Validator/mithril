package rpcserver

import (
	"bytes"

	"errors"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"

	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// Like pauseHistoryBankhashRead, this callback reaches actual cold SST reads.
// Only uncached point data-block loads count, not footer/index/filter reads.
// The one-SST fixture calibrates two real lookups before arming the callback.
type historyReselectionFS struct {
	vfs.FS
	onRead func(int) error
	reads  int
}

type historyReselectionFile struct {
	vfs.File
	fs *historyReselectionFS
}

func (fs *historyReselectionFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	file, err := fs.FS.Open(name, opts...)
	if err == nil && filepath.Ext(name) == ".sst" {
		return &historyReselectionFile{File: file, fs: fs}, nil
	}
	return file, err
}

func (file *historyReselectionFile) ReadAt(data []byte, offset int64) (int, error) {
	var pcs [64]uintptr
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs[:])])
	lookup, dataBlock := false, false
	for {
		frame, more := frames.Next()
		lookup = lookup || strings.HasSuffix(frame.Function, ".(*AccountsDb).GetBankHashForSlot")
		dataBlock = dataBlock || (strings.HasPrefix(frame.Function, "github.com/cockroachdb/pebble/v2/sstable.(*singleLevelIterator[") &&
			strings.HasSuffix(frame.Function, "]).loadDataBlock"))
		if !more {
			break
		}
	}
	if lookup && dataBlock {
		file.fs.reads++
		if file.fs.onRead != nil {
			if err := file.fs.onRead(file.fs.reads); err != nil {
				return 0, err
			}
		}
	}
	return file.File.ReadAt(data, offset)
}

func historyReselectionHook(t *testing.T, server *RpcServer, hook func(int) error) *historyReselectionFS {
	t.Helper()
	require.NotNil(t, hook)
	require.NoError(t, server.acctsDb.BankHashStore.Flush())
	require.NoError(t, server.acctsDb.BankHashStore.Close())
	directory := filepath.Join(filepath.Dir(server.acctsDb.AcctsDir), "bankhash_db")
	tables, err := filepath.Glob(filepath.Join(directory, "*.sst"))
	require.NoError(t, err)
	require.Len(t, tables, 1, "the logical-read calibration requires one small bankhash SST")
	fs := &historyReselectionFS{FS: vfs.Default, onRead: func(int) error { return nil }}
	cache := pebble.NewCache(0)
	defer cache.Unref()
	db, err := pebble.Open(directory,
		&pebble.Options{FS: fs, Cache: cache, DisableAutomaticCompactions: true})
	require.NoError(t, err)
	server.acctsDb.BankHashStore = db
	bank, durable := server.rootedBank.Load(), server.acctsDb.DurableThrough()
	version, stable := server.acctsDb.CommittedAccountVersion()
	require.True(t, stable)
	for call := 1; call <= 2; call++ {
		hash, err := server.acctsDb.GetBankHashForSlot(20)
		require.NoError(t, err)
		require.Len(t, hash, 32)
		require.Equal(t, call, fs.reads, "one uncached data-block load per actual point lookup")
	}
	current, stable := server.acctsDb.CommittedAccountVersion()
	require.True(t, stable)
	require.Equal(t, version, current)
	require.Equal(t, durable, server.acctsDb.DurableThrough())
	require.Same(t, bank, server.rootedBank.Load())
	fs.reads, fs.onRead = 0, hook
	return fs
}

func historyReselectionCommit(server *RpcServer, slot uint64) error {
	_, err := server.acctsDb.CommitBatch([]accounts.SlotDelta{{Slot: slot,
		Delta: []*accounts.Account{{Key: solana.PublicKey{201}, Lamports: slot}}}}, slot, nil, nil)
	return err
}

func TestHistoryReselectionStatusBudget(t *testing.T) {
	for _, change := range []string{"stable", "changed", "cache-changed"} {
		t.Run(change, func(t *testing.T) {
			server, block, _, _ := signatureStatusFixture(t)
			metadata, err := transactionhistory.UnmarshalMetadata(block.Records[0].Metadata)
			require.NoError(t, err)
			metadata.InnerInstructions = []transactionhistory.InnerInstructionGroup{{Index: 0}}
			for range 16 {
				metadata.InnerInstructions[0].Instructions = append(metadata.InnerInstructions[0].Instructions,
					transactionhistory.InnerInstruction{ProgramIDIndex: 1, Data: bytes.Repeat([]byte{1}, 10<<10)})
			}
			block.Records[0].Metadata, err = metadata.MarshalBinary()
			require.NoError(t, err)
			require.NoError(t, server.transactionHistory.WriteBlock(block))
			fs := historyReselectionHook(t, server, func(read int) error {
				if read == 1 {
					if change == "changed" {
						return historyReselectionCommit(server, 30)
					}
					if change == "cache-changed" {
						view, err := server.resultCache.Lookup(nil)
						if err != nil {
							return err
						}
						return server.resultCache.Publish(txstatus.ResultBank{
							ID:     txstatus.ResultBankID{Slot: 21, Blockhash: solana.Hash{21}},
							Parent: view.Tip, Complete: true})
					}
				}
				return nil
			})
			signatures := make([]solana.Signature, 24)
			for i := range signatures {
				signatures[i] = block.Records[0].FirstSignature
			}
			view, err := server.readSignatureStatuses(t.Context(), signatures, signatureStatusConfig{history: true})
			if change != "stable" {
				require.ErrorIs(t, err, transactionhistory.ErrLimit, "the second attempt must not reset the shared budget")
				require.Equal(t, txstatus.ResultView{}, view, "partially selected statuses must not escape")
				require.Greater(t, fs.reads, len(signatures), "the first attempt completed before reselection exhausted the remaining budget")
			} else {
				require.NoError(t, err)
				require.Len(t, view.Results, len(signatures))
				for _, result := range view.Results {
					require.True(t, result.Found && result.Finalized)
				}
			}
			require.Zero(t, len(server.transactionHistoryReads))
		})
	}
	joined := errors.Join(errHistoryViewChanged, errors.New("snapshot close failed"))
	require.ErrorIs(t, joined, errHistoryViewChanged)
	require.NotEqual(t, errHistoryViewChanged, joined, "only the pure sentinel permits another attempt")
}
