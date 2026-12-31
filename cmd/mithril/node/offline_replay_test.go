package node

import (
	"os"
	"syscall"
	"testing"

	"github.com/spf13/cobra"
)

func TestNodeStartupLeavesOtherCommandsAlone(t *testing.T) {
	root := &cobra.Command{Use: "mithril"}
	root.PersistentFlags().String("config", "", "")
	run := &cobra.Command{Use: "run"}
	root.AddCommand(run, &cobra.Command{Use: "mcp"}, &cobra.Command{Use: "backtest"})

	for _, tc := range []struct {
		name        string
		argv        []string
		stopStartup bool
	}{
		{"monitor", []string{"mithril", "mcp"}, false},
		{"run is a monitor argument", []string{"mithril", "mcp", "run"}, false},
		{"run is a flag value", []string{"mithril", "--config", "run", "mcp"}, false},
		{"backtest", []string{"mithril", "backtest"}, false},
		{"node", []string{"mithril", "--config", "node config.toml", "run"}, true},
		{"unknown role", []string{"mithril", "unknown"}, true},
		{"unknown executable", []string{"run", "mcp"}, true},
		{"no arguments", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := checkOtherMithrilCommand(run, tc.argv, nil); (err != nil) != tc.stopStartup {
				t.Fatalf("checkOtherMithrilCommand(%q) = %v, want startup blocked: %v", tc.argv, err, tc.stopStartup)
			}
		})
	}
	if err := checkOtherMithrilCommand(run, nil, os.ErrProcessDone); err != nil {
		t.Fatalf("confirmed exit blocked startup: %v", err)
	}
	for _, unreadable := range []error{os.ErrPermission, os.ErrNotExist, syscall.ESRCH, syscall.EINVAL} {
		if err := checkOtherMithrilCommand(run, nil, unreadable); err == nil {
			t.Errorf("unconfirmed exit (%v) did not block startup", unreadable)
		}
	}
}

func TestShouldCheckOtherMithril(t *testing.T) {
	for _, tc := range []struct {
		name              string
		backtest, offline bool
		want              bool
	}{
		{"normal run", false, false, true},
		{"offline replay", false, true, false},
		{"backtest", true, false, false},
		{"backtest (always offline)", true, true, false},
	} {
		if got := shouldCheckOtherMithril(tc.backtest, tc.offline); got != tc.want {
			t.Errorf("%s: shouldCheckOtherMithril(backtest=%v, offline=%v) = %v, want %v", tc.name, tc.backtest, tc.offline, got, tc.want)
		}
	}
}
