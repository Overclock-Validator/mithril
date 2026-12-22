package snapshotbuild

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

const partialSuffix = ".partial"

// Archive is one finished snapshot file.
type Archive struct {
	Name string
	Slot uint64
	Base uint64 // the full snapshot an incremental one builds on; 0 for a full one
	Hash string
	Size int64
}

func (a Archive) Incremental() bool { return a.Base != 0 }

func (a Archive) fileName() string {
	if a.Incremental() {
		return fmt.Sprintf("incremental-snapshot-%d-%d-%s.tar.zst", a.Base, a.Slot, a.Hash)
	}
	return fmt.Sprintf("snapshot-%d-%s.tar.zst", a.Slot, a.Hash)
}

var archiveName = regexp.MustCompile(`^(?:incremental-snapshot-(\d+)|snapshot)-(\d+)-([1-9A-HJ-NP-Za-km-z]+)\.tar\.zst$`)

// ParseName reads the name of a snapshot archive.
func ParseName(name string) (Archive, bool) {
	m := archiveName.FindStringSubmatch(name)
	if m == nil {
		return Archive{}, false
	}
	a := Archive{Name: name, Hash: m[3]}
	var err, baseErr error
	a.Slot, err = strconv.ParseUint(m[2], 10, 64)
	if m[1] != "" {
		a.Base, baseErr = strconv.ParseUint(m[1], 10, 64)
	}
	return a, err == nil && baseErr == nil && a.fileName() == name
}

// List returns the finished archives in dir.
func List(dir string) ([]Archive, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var out []Archive
	for _, e := range entries {
		a, ok := ParseName(e.Name())
		if !ok || !e.Type().IsRegular() {
			continue
		}
		info, err := e.Info()
		if errors.Is(err, os.ErrNotExist) {
			continue // pruned since the directory was read
		}
		if err != nil {
			return nil, err
		}
		a.Size = info.Size()
		out = append(out, a)
	}
	return out, nil
}

func newestFull(list []Archive) *Archive {
	var newest *Archive
	for i := range list {
		if a := &list[i]; !a.Incremental() && (newest == nil || a.Slot > newest.Slot) {
			newest = a
		}
	}
	return newest
}

// newestIncremental returns the newest incremental snapshot on top of base.
func newestIncremental(list []Archive, base uint64) *Archive {
	var newest *Archive
	for i := range list {
		if a := &list[i]; a.Incremental() && a.Base == base && (newest == nil || a.Slot > newest.Slot) {
			newest = a
		}
	}
	return newest
}

// prune keeps the newest keepFull full snapshots. The newest one keeps two
// incremental snapshots, so that a node that was just sent to the older of
// them still finds it, and the others keep one, for a node that is still
// downloading that full snapshot.
func prune(dir string, keepFull int) error {
	list, err := List(dir)
	if err != nil {
		return err
	}
	left := list
	keep := make(map[string]bool)
	for i := range keepFull {
		f := newestFull(left)
		if f == nil {
			break
		}
		keep[f.Name] = true
		increments := 1
		if i == 0 {
			increments = 2
		}
		for range increments {
			if inc := newestIncremental(left, f.Slot); inc != nil {
				keep[inc.Name] = true
				left = without(left, inc.Name)
			}
		}
		left = without(left, f.Name)
	}
	for _, a := range list {
		if !keep[a.Name] {
			err = errors.Join(err, os.Remove(filepath.Join(dir, a.Name)))
		}
	}
	return err
}

func without(list []Archive, name string) []Archive {
	out := make([]Archive, 0, len(list))
	for _, a := range list {
		if a.Name != name {
			out = append(out, a)
		}
	}
	return out
}

func removeUnfinished(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		name, ok := strings.CutSuffix(e.Name(), partialSuffix)
		if !ok {
			continue
		}
		if _, isArchive := ParseName(name); isArchive || name == baseFile {
			err = errors.Join(err, os.Remove(filepath.Join(dir, e.Name())))
		}
	}
	return err
}
