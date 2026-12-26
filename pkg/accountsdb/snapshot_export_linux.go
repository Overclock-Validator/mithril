//go:build linux

package accountsdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	maxUint64Div10  = math.MaxUint64 / 10
	maxUint64Mod10  = math.MaxUint64 % 10
	direntReclenOff = int(unsafe.Offsetof(unix.Dirent{}.Reclen))
	direntTypeOff   = int(unsafe.Offsetof(unix.Dirent{}.Type))
	direntNameOff   = int(unsafe.Offsetof(unix.Dirent{}.Name))
)

func parseUint64Bytes(b []byte) (uint64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	var v uint64
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if v > maxUint64Div10 || (v == maxUint64Div10 && d > maxUint64Mod10) {
			return 0, false
		}
		v = v*10 + d
	}
	return v, true
}

// parseDataFileNameBytes parses "<slot>.<fileId>" directly from a directory
// entry byte slice without allocating a Go string.
func parseDataFileNameBytes(name []byte) (uint64, uint64, bool) {
	dot := bytes.IndexByte(name, '.')
	if dot <= 0 || dot >= len(name)-1 {
		return 0, 0, false
	}
	slot, ok := parseUint64Bytes(name[:dot])
	if !ok {
		return 0, 0, false
	}
	fileId, ok := parseUint64Bytes(name[dot+1:])
	if !ok {
		return 0, 0, false
	}
	return slot, fileId, true
}

var (
	segManifestSuffixBytes        = []byte(segManifestSuffix)
	segManifestRewoundSuffixBytes = []byte(segManifestRewoundSuffix)
	manifestTmpSuffixBytes        = []byte(segManifestTmpSuffix)
)

func isTrackedManifestBytes(name []byte) bool {
	if bytes.HasSuffix(name, manifestTmpSuffixBytes) {
		return false
	}
	return bytes.HasSuffix(name, segManifestSuffixBytes) || bytes.HasSuffix(name, segManifestRewoundSuffixBytes)
}

// scanAccountsDir enumerates one accounts directory using raw Linux getdents64
// into a single reusable 64 KiB buffer so scanning ~500k bootstrap AppendVecs
// produces zero per-file DirEntry or string allocations on the Go heap.
func (db *AccountsDb) scanAccountsDir(
	ctx context.Context,
	dir string,
	throughSlot uint64,
	includeParked bool,
	manifests map[string]struct{},
	data []inventoryDataFile,
) ([]inventoryDataFile, error) {
	f, err := os.Open(dir)
	if err != nil {
		return data, fmt.Errorf("accountsdb: open %s for full snapshot: %w", dir, err)
	}
	defer f.Close()

	fd := int(f.Fd())
	buf := make([]byte, 64<<10)
	isMainDir := dir == db.AcctsDir
	var yieldTicks int

	for {
		if err := ctx.Err(); err != nil {
			return data, err
		}
		if db.IsFoldDiskBusy() {
			select {
			case <-ctx.Done():
				return data, ctx.Err()
			case <-time.After(2 * time.Millisecond):
			}
		}
		n, rerr := unix.ReadDirent(fd, buf)
		if rerr != nil {
			if rerr == syscall.EINTR {
				continue
			}
			return data, fmt.Errorf("accountsdb: getdents %s for full snapshot: %w", dir, rerr)
		}
		if n <= 0 {
			break
		}
		var off int
		for off < n {
			if off+direntNameOff > n {
				break
			}
			reclen := int(binary.NativeEndian.Uint16(buf[off+direntReclenOff:]))
			if reclen < direntNameOff || off+reclen > n {
				break
			}
			dtype := buf[off+direntTypeOff]
			nameSlice := buf[off+direntNameOff : off+reclen]
			if nul := bytes.IndexByte(nameSlice, 0); nul >= 0 {
				nameSlice = nameSlice[:nul]
			}
			off += reclen

			if len(nameSlice) == 0 || (len(nameSlice) == 1 && nameSlice[0] == '.') || (len(nameSlice) == 2 && nameSlice[0] == '.' && nameSlice[1] == '.') {
				continue
			}
			if dtype == unix.DT_DIR {
				continue
			}
			if isTrackedManifestBytes(nameSlice) {
				if isMainDir {
					if bytes.HasSuffix(nameSlice, segManifestSuffixBytes) {
						stem := nameSlice[:len(nameSlice)-len(segManifestSuffixBytes)]
						mslot, _, mok := parseDataFileNameBytes(stem)
						if !mok || mslot <= throughSlot {
							manifests[string(nameSlice)] = struct{}{}
						}
					} else if includeParked && bytes.HasSuffix(nameSlice, segManifestRewoundSuffixBytes) {
						manifests[string(nameSlice)] = struct{}{}
					}
				}
				continue
			}
			slot, fileId, ok := parseDataFileNameBytes(nameSlice)
			if !ok || slot > throughSlot || db.appendVecDir(fileId) != dir {
				continue
			}
			data = append(data, inventoryDataFile{
				slot:   slot,
				fileId: fileId,
				size:   -1,
			})
		}
		yieldTicks++
		if yieldTicks&15 == 0 && db.IsFoldDiskBusy() {
			select {
			case <-ctx.Done():
				return data, ctx.Err()
			case <-time.After(2 * time.Millisecond):
			}
		}
	}
	return data, nil
}
