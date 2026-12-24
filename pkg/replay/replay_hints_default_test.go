package replay

import "testing"

// Replay hints follow the node's choice (on with account history, off
// without) unless the environment says 0 or 1.
func TestReplayHintsChoice(t *testing.T) {
	for _, tc := range []struct {
		env      string
		fallback bool
		want     bool
	}{
		{"", true, true},   // account history on
		{"", false, false}, // a plain node, a replay benchmark
		{"1", false, true}, // forced on
		{"0", true, false}, // forced off
		{"yes", true, true},
		{"yes", false, false},
	} {
		if got := replayHintsChoice(tc.env, tc.fallback); got != tc.want {
			t.Errorf("env %q, node default %t: got %t", tc.env, tc.fallback, got)
		}
	}
	was, env := replayHintsEnabled, replayHintsEnv
	defer func() { replayHintsEnabled, replayHintsEnv = was, env }()
	replayHintsEnv = ""
	DefaultReplayHints(true)
	if !ReplayHintsEnabled() {
		t.Fatal("not on by the node's choice")
	}
	replayHintsEnv = "0"
	DefaultReplayHints(true)
	if ReplayHintsEnabled() {
		t.Fatal("the environment did not turn them off")
	}
}
