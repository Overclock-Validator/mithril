//go:build !linux

package accountsdb

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
)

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
		entries, err := f.ReadDir(4096)
		if err != nil && err != io.EOF {
			return data, fmt.Errorf("accountsdb: readdir %s for full snapshot: %w", dir, err)
		}
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			name := e.Name()
			if isTrackedManifestName(name) {
				if dir == db.AcctsDir {
					if strings.HasSuffix(name, segManifestSuffix) {
						mslot, _, mok := parseDataFileName(strings.TrimSuffix(name, segManifestSuffix))
						if !mok || mslot <= throughSlot {
							manifests[name] = struct{}{}
						}
					} else if includeParked && strings.HasSuffix(name, segManifestRewoundSuffix) {
						manifests[name] = struct{}{}
					}
				}
				continue
			}
			slot, fileId, ok := parseDataFileName(name)
			if !ok || slot > throughSlot || db.appendVecDir(fileId) != dir {
				continue
			}
			data = append(data, inventoryDataFile{
				slot:   slot,
				fileId: fileId,
				size:   -1,
			})
		}
		if err == io.EOF || len(entries) == 0 {
			break
		}
	}
	return data, nil
}
