package accountsdb

import (
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/cockroachdb/pebble/v2"

	"github.com/stretchr/testify/require"
)

// Pin the original v1 wire layout independently of the current decoder. In
// particular the old reader used equality with 1, not a bit mask, for undo.
func TestManifestV1BooleanCompatibility(t *testing.T) {
	for _, prevValid := range []bool{false, true} {
		for _, vote := range []bool{false, true} {
			m := &SegmentManifest{Kind: ManifestKindFold, ThroughSlot: 20, FileId: 2,
				Records: []ManifestRecord{{Pubkey: [32]byte{1}, PrevValid: prevValid, Vote: vote,
					Prev: AccountIndexEntry{Slot: 10, FileId: 1, Offset: 136}}}}
			raw := m.encode()
			require.Equal(t, uint32(1), binary.LittleEndian.Uint32(raw[4:8]))
			// Fixed prefix + empty bankhash count + empty context length + record count.
			const recordStart = 4 + 4 + 1 + 5*8 + 4 + 4 + 4 + 8
			const booleanOffset = recordStart + 32 + 8 + 8
			require.LessOrEqual(t, raw[booleanOffset], byte(1))
			require.Equal(t, prevValid, raw[booleanOffset] == 1, "legacy undo decision")
			var previous AccountIndexEntry
			previous.Unmarshal((*[24]byte)(raw[booleanOffset+1 : booleanOffset+25]))
			require.Equal(t, m.Records[0].Prev, previous)
			require.Equal(t, crc32.ChecksumIEEE(raw[:len(raw)-4]), binary.LittleEndian.Uint32(raw[len(raw)-4:]))

			// Earlier versions of this RPC branch emitted bit 1 as a vote hint. The
			// fixed reader accepts those files; an explicit rewrite emits a boolean.
			raw[booleanOffset] |= 2
			binary.LittleEndian.PutUint32(raw[len(raw)-4:], crc32.ChecksumIEEE(raw[:len(raw)-4]))
			dir := t.TempDir()
			path := segmentManifestPath(dir, 20, 2)
			require.NoError(t, os.WriteFile(path, raw, 0600))
			got, err := ReadSegmentManifest(path)
			require.NoError(t, err)
			require.Equal(t, prevValid, got.Records[0].PrevValid)
			require.True(t, got.Records[0].Vote)
			require.NoError(t, WriteSegmentManifest(dir, got))
			canonical, err := os.ReadFile(path)
			require.NoError(t, err)
			require.LessOrEqual(t, canonical[booleanOffset], byte(1))
		}
	}
}

// A structurally valid, CRC-valid manifest with invalid record metadata must
// fail before changing the index, and must not be deleted as an orphan.
func TestManifestVoteRecoveryMetadataErrorPreservesFiles(t *testing.T) {
	for _, kind := range []string{"offset", "pubkey", "payload"} {
		t.Run(kind, func(t *testing.T) {
			db, _ := newFoldTestDb(t)
			defer db.CloseDb()
			vote := foldAcct(1, 10, nil)
			vote.Owner = addresses.VoteProgramAddr
			res := commitTestBatch(t, db, 10, vote)
			path := segmentManifestPath(db.AcctsDir, 10, res.FileId)
			m, err := ReadSegmentManifest(path)
			require.NoError(t, err)
			dataPath := filepath.Join(db.AcctsDir, SegmentDataName(10, res.FileId))
			switch kind {
			case "offset":
				m.Records[0].Offset = ^uint64(0)
			case "pubkey":
				m.Records[0].Pubkey[0]++
			case "payload":
				data, err := os.ReadFile(dataPath)
				require.NoError(t, err)
				binary.LittleEndian.PutUint64(data[dataLenOffset:], ^uint64(0))
				require.NoError(t, os.WriteFile(dataPath, data, 0600))
				m.DataCRC = crc32.ChecksumIEEE(data)
			}
			require.NoError(t, WriteSegmentManifest(db.AcctsDir, m))
			require.NoError(t, db.Index.Delete(metaKeyLastBatch, pebble.Sync))
			require.NoError(t, db.Index.Delete(voteIndexKey(vote.Key), pebble.Sync))
			before := snapshotIndex(t, db)
			_, err = db.RecoverFoldState()
			require.ErrorContains(t, err, "restore vote candidates")
			require.Equal(t, before, snapshotIndex(t, db))
			require.FileExists(t, path)
			require.FileExists(t, dataPath)
			_, haveMeta, err := db.readFoldMeta()
			require.NoError(t, err)
			require.False(t, haveMeta)
		})
	}
}
