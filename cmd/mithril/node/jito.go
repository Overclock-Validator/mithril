package node

import (
	"context"
	"fmt"

	"github.com/Overclock-Validator/mithril/pkg/blockprod"
	"github.com/Overclock-Validator/mithril/pkg/harmonic"
	"github.com/Overclock-Validator/mithril/pkg/identity"
	"github.com/Overclock-Validator/mithril/pkg/jito"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	solana "github.com/gagliardetto/solana-go"
	"github.com/spf13/pflag"
)

// jitoSettings is the validated [jito] section.
type jitoSettings struct {
	enabled            bool
	blockEngine        harmonic.Endpoint
	insecureSkipVerify bool
	// tips lacks the vote account and identity, which come from [validator].
	tips harmonic.TipConfig
}

// registerJitoFlags adds a flag for each [jito] key.
func registerJitoFlags(flags *pflag.FlagSet) {
	flags.Bool("jito-enabled", false, "Run Jito Block Engine bundles in leader slots (validator mode)")
	flags.String("jito-block-engine-url", "", "Jito Block Engine URL (http:// or https://)")
	flags.String("jito-block-engine-tls-domain", "", "TLS server name override for the Block Engine")
	flags.Bool("jito-tls-cert-verify", true, "Verify the Block Engine's TLS certificate (false for development only)")
	flags.String("jito-tip-payment-program", "", "Tip payment program")
	flags.String("jito-tip-distribution-program", "", "Tip distribution program")
	flags.String("jito-merkle-root-upload-authority", "", "Merkle root upload authority for tip distribution accounts")
	flags.Int64("jito-commission-bps", 0, "Validator commission on tips, in basis points (0-10000)")
}

// loadJitoSettings reads [jito]. Jito is off unless enabled, and then every
// key it needs must be valid.
func loadJitoSettings(get optionGetters) (jitoSettings, error) {
	s := jitoSettings{enabled: get.getBool("jito-enabled", "jito.enabled")}
	if !s.enabled {
		return s, nil
	}
	var err error
	if s.blockEngine, err = harmonic.ParseEndpoint(get.getString("jito-block-engine-url", "jito.block_engine_url"),
		get.getString("jito-block-engine-tls-domain", "jito.block_engine_tls_domain")); err != nil {
		return s, fmt.Errorf("jito.block_engine_url: %w", err)
	}
	s.insecureSkipVerify = !get.getBool("jito-tls-cert-verify", "jito.tls_cert_verify")
	for _, key := range []struct {
		flag, name string
		dst        *solana.PublicKey
	}{
		{"jito-tip-payment-program", "jito.tip_payment_program", &s.tips.TipPaymentProgram},
		{"jito-tip-distribution-program", "jito.tip_distribution_program", &s.tips.TipDistributionProgram},
		{"jito-merkle-root-upload-authority", "jito.merkle_root_upload_authority", &s.tips.MerkleRootUploadAuthority},
	} {
		value := get.getString(key.flag, key.name)
		if value == "" {
			return s, fmt.Errorf("%s is required when jito.enabled=true", key.name)
		}
		if *key.dst, err = solana.PublicKeyFromBase58(value); err != nil {
			return s, fmt.Errorf("%s: %w", key.name, err)
		}
	}
	bps := get.getInt64("jito-commission-bps", "jito.commission_bps")
	if bps < 0 || bps > 10_000 {
		return s, fmt.Errorf("jito.commission_bps must be between 0 and 10000, got %d", bps)
	}
	s.tips.CommissionBps = uint16(bps)
	return s, nil
}

// startJito runs the Jito service until the returned stop function, which
// waits for it to finish. The service's hooks must be given to the leader loop
// with GateTPU set.
func startJito(ctx context.Context, s jitoSettings, holder *identity.Holder, voteAccount solana.PublicKey,
	tpu harmonic.PacketSink, txV1Enabled func() bool,
) (blockprod.LeaderHooks, func(), error) {
	tips := s.tips
	tips.VoteAccount = voteAccount
	tips.Identity = holder
	service, err := jito.NewService(jito.Config{
		BlockEngine:        s.blockEngine,
		InsecureSkipVerify: s.insecureSkipVerify,
		Tips:               tips,
		TPU:                tpu,
		TxV1Enabled:        txV1Enabled,
	})
	if err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		service.Run(ctx)
	}()
	mlog.Log.Infof("Jito enabled: block engine %s", s.blockEngine.Target)
	return service.Hooks(), func() {
		cancel()
		<-done
	}, nil
}
