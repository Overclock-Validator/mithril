// Package jito connects a validator to a Jito Block Engine and runs its
// bundles in the validator's own leader slots, beside the TPU.
package jito

import (
	"context"
	"errors"
	"net"
	"sync"

	"github.com/Overclock-Validator/mithril/pkg/blockprod"
	"github.com/Overclock-Validator/mithril/pkg/harmonic"
	"github.com/Overclock-Validator/mithril/pkg/tpu/sigverify"
	"github.com/gagliardetto/solana-go"
)

var errNoFeeInfo = errors.New("no block builder from the Block Engine")

// Config configures a Service.
type Config struct {
	BlockEngine        harmonic.Endpoint
	InsecureSkipVerify bool
	// Tips configures the tip crank. Its Identity also authenticates the
	// session.
	Tips harmonic.TipConfig
	// TPU takes the Block Engine's packets.
	TPU         harmonic.PacketSink
	TxV1Enabled sigverify.TxV1Enabled
	// Dialer replaces the TCP dialer, for tests.
	Dialer func(ctx context.Context, addr string) (net.Conn, error)
}

// Service runs the Block Engine session and the bundle stage. Block Engine
// failures never stop the validator; its leader slots are then built from the
// TPU alone.
type Service struct {
	blockEngine *BlockEngine
	stage       *Stage
}

func NewService(cfg Config) (*Service, error) {
	if cfg.TPU == nil {
		return nil, errors.New("jito service needs the TPU")
	}
	crank, err := harmonic.NewTipCrank(cfg.Tips)
	if err != nil {
		return nil, err
	}
	s := &Service{}
	s.stage = NewStage(StageConfig{
		// Without a block builder there is no crank, so no bundle runs.
		Crank: func(bank *blockprod.WorkingBank) ([]*solana.Transaction, error) {
			fee, ok := s.blockEngine.FeeInfo()
			if !ok {
				return nil, errNoFeeInfo
			}
			return crank.Build(bank, fee, "")
		},
		TipPaymentProgram: cfg.Tips.TipPaymentProgram,
		TxV1Enabled:       cfg.TxV1Enabled,
	})
	s.blockEngine = NewBlockEngine(BlockEngineConfig{
		Endpoint:           cfg.BlockEngine,
		InsecureSkipVerify: cfg.InsecureSkipVerify,
		Identity:           cfg.Tips.Identity,
		Packets:            cfg.TPU,
		Bundles:            s.stage.Add,
		Dialer:             cfg.Dialer,
	})
	return s, nil
}

// Run runs the session and the stage until ctx ends.
func (s *Service) Run(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Go(func() { s.stage.Run(ctx) })
	wg.Go(func() { s.blockEngine.Run(ctx) })
	wg.Wait()
}

// Hooks opens every leader slot to the TPU and to the stage's bundles.
func (s *Service) Hooks() blockprod.LeaderHooks {
	return hooks{stage: s.stage}
}

type hooks struct {
	stage *Stage
}

func (h hooks) SlotStarted(info blockprod.LeaderSlotInfo) {
	info.Bank.AllowTPU()
	h.stage.Open(info.Bank, info.End)
}

func (h hooks) SlotEnding(slot uint64) { h.stage.Close(slot) }

func (h hooks) SlotAborted(slot uint64, _ string) { h.stage.Close(slot) }
