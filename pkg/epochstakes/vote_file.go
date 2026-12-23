package epochstakes

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"

	"github.com/gagliardetto/solana-go"
)

// Vote account contents, one file per epoch.
//
// Replay needs a few fields of each vote account in an epoch's stakes, and
// keeps those in the state file. A snapshot for other validators has to carry
// the accounts whole, as they were when the stakes were taken. Those contents
// are a few megabytes per epoch and only a snapshot reads them, so they are in
// files of their own, written once.
const (
	voteFilesDir   = "epoch_votes"
	voteFileMagic  = "MVOTES01"
	keepVoteEpochs = 6 // as many as replay keeps stakes for
	maxVoteData    = 10 << 20
)

// voteFileMu is for a boundary that is computed again, on another fork, while
// the first result is still being written.
var voteFileMu sync.Mutex

// VoteContents maps a vote account to its data.
type VoteContents map[solana.PublicKey][]byte

// Contents returns the vote account data an epoch boundary left in the
// snapshot, or nil if any is missing.
func (s Snapshot) Contents() VoteContents {
	out := make(VoteContents, len(s.VoteAccounts))
	for key, account := range s.VoteAccounts {
		if account == nil || account.Data == nil {
			return nil
		}
		out[key] = account.Data
	}
	return out
}

func voteFile(root string, epoch uint64) string {
	return filepath.Join(root, voteFilesDir, strconv.FormatUint(epoch, 10))
}

// SaveVoteContents writes the file for epoch and deletes those of epochs that
// are no longer kept.
func SaveVoteContents(root string, epoch uint64, votes VoteContents) error {
	voteFileMu.Lock()
	defer voteFileMu.Unlock()
	var buf bytes.Buffer
	buf.WriteString(voteFileMagic)
	word := func(n uint64) { buf.Write(binary.LittleEndian.AppendUint64(nil, n)) }
	word(epoch)
	word(uint64(len(votes)))
	keys := make([]solana.PublicKey, 0, len(votes))
	for key := range votes {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i][:], keys[j][:]) < 0 })
	for _, key := range keys {
		buf.Write(key[:])
		word(uint64(len(votes[key])))
		buf.Write(votes[key])
	}
	sum := sha256.Sum256(buf.Bytes())
	buf.Write(sum[:])

	dir := filepath.Join(root, voteFilesDir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	path := voteFile(root, epoch)
	partial := path + ".tmp"
	if err := writeSynced(partial, buf.Bytes()); err != nil {
		_ = os.Remove(partial)
		return fmt.Errorf("write vote accounts of epoch %d: %w", epoch, err)
	}
	if err := os.Rename(partial, path); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		old, err := strconv.ParseUint(entry.Name(), 10, 64)
		if err == nil && old+keepVoteEpochs <= epoch {
			_ = os.Remove(filepath.Join(dir, entry.Name()))
		}
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

func writeSynced(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	return errors.Join(err, f.Sync(), f.Close())
}

// HasVoteContents reports whether any epoch was recorded at root.
func HasVoteContents(root string) bool {
	entries, err := os.ReadDir(filepath.Join(root, voteFilesDir))
	return err == nil && len(entries) > 0
}

// RemoveVoteContents deletes what an earlier store at root recorded.
func RemoveVoteContents(root string) error { return os.RemoveAll(filepath.Join(root, voteFilesDir)) }

// LoadVoteContents reads the file for epoch. The error is fs.ErrNotExist if
// this node has not recorded that epoch.
func LoadVoteContents(root string, epoch uint64) (VoteContents, error) {
	raw, err := os.ReadFile(voteFile(root, epoch))
	if err != nil {
		return nil, err
	}
	damaged := fmt.Errorf("vote accounts of epoch %d: the file is damaged", epoch)
	const head = len(voteFileMagic) + 16
	if len(raw) < head+sha256.Size || string(raw[:len(voteFileMagic)]) != voteFileMagic {
		return nil, damaged
	}
	body := raw[:len(raw)-sha256.Size]
	if sha256.Sum256(body) != [32]byte(raw[len(body):]) || binary.LittleEndian.Uint64(body[len(voteFileMagic):]) != epoch {
		return nil, damaged
	}
	count := binary.LittleEndian.Uint64(body[head-8:])
	out := make(VoteContents)
	for body = body[head:]; count > 0; count-- {
		if len(body) < 40 {
			return nil, damaged
		}
		key, size := solana.PublicKey(body[:32]), binary.LittleEndian.Uint64(body[32:])
		body = body[40:]
		if size > maxVoteData || size > uint64(len(body)) {
			return nil, damaged
		}
		out[key], body = body[:size:size], body[size:]
	}
	if len(body) != 0 {
		return nil, damaged
	}
	return out, nil
}
