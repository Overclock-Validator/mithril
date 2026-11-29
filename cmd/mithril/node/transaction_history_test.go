package node

import (
	"math"

	"testing"
)

func TestTransactionHistoryConfig(t *testing.T) {
	valid := transactionHistoryConfig{Enabled: true, RetentionSlots: 16384, MaxMiB: 1024, ReserveMiB: 2048}
	for _, test := range []struct {
		name, cluster, mode string
		port                int
		cfg                 transactionHistoryConfig
		wantError           bool
	}{
		{"observer", "alpenglow", "verifying", 8899, valid, false},
		{"mainnet_observer", "mainnet", "verifying", 8899, valid, false},
		{"disabled", "mainnet-beta", "validator", 0, transactionHistoryConfig{}, false},
		{"voting", "alpenglow", "validator", 8899, valid, true},
		{"mainnet_voting", "mainnet", "validator", 8899, valid, true},
		{"other_cluster", "devnet", "verifying", 8899, valid, true},
		{"unknown_mode", "alpenglow", "", 8899, valid, true},
		{"rpc_off", "alpenglow", "verifying", 0, valid, true},
		{"invalid_port", "alpenglow", "verifying", 65536, valid, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := test.cfg.validate(test.cluster, test.mode, test.port)
			if (err != nil) != test.wantError {
				t.Fatalf("validation error = %v, want error %v", err, test.wantError)
			}
		})
	}
	for _, field := range []string{"slots", "size", "reserve"} {
		for _, value := range []int64{-1, 0, math.MaxInt64} {
			cfg := valid
			switch field {
			case "slots":
				cfg.RetentionSlots = value
			case "size":
				cfg.MaxMiB = value
			case "reserve":
				cfg.ReserveMiB = value
			}
			if field == "slots" && value == math.MaxInt64 {
				continue // Slots are compared and subtracted without byte conversion.
			}
			if err := cfg.validate("alpenglow", "verifying", 8899); err == nil {
				t.Fatalf("accepted %s = %d", field, value)
			}
		}
	}
}
