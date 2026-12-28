package gossip

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/version"
)

func TestNewContactInfoAdvertisesBuildVersion(t *testing.T) {
	savedVersion, savedCommit := version.Version, version.GitCommit
	t.Cleanup(func() { version.Version, version.GitCommit = savedVersion, savedCommit })

	for _, tc := range []struct {
		version, commit string
		want            Version
	}{
		{"v0.3.0", "3bf1df81", Version{Minor: 3, Commit: 0x3bf1df81}},
		{"1.20.300", "3bf1df81aabbccdd", Version{Major: 1, Minor: 20, Patch: 300, Commit: 0x3bf1df81}},
		{"v0.1.0-alpha.1", "3bf1df81", Version{Minor: 1, Commit: 0x3bf1df81}},
		{"dev", "3bf1df81", Version{Commit: 0x3bf1df81}},
		{"v1.2", "3bf1df81", Version{Commit: 0x3bf1df81}},
		{"v1.2.65536", "3bf1df81", Version{Commit: 0x3bf1df81}},
		{"v0.3.0", "3bf1df8", Version{Minor: 3}},
		{"v0.3.0", "not-a-commit", Version{Minor: 3}},
	} {
		version.Version, version.GitCommit = tc.version, tc.commit
		tc.want.Client = ClientIDMithril
		info, err := NewContactInfo(Pubkey{1}, 1234, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if info.Version != tc.want {
			t.Errorf("version %q commit %q: advertised %+v, want %+v", tc.version, tc.commit, info.Version, tc.want)
		}
	}
}
