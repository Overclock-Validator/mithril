package node

import (
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
)

type rpcExecutionPublicationProbe struct {
	root uint64
	bank *replay.ChainTipSnapshot
}

func (*rpcExecutionPublicationProbe) SetSlotCtx(*sealevel.SlotCtx) {}
func (p *rpcExecutionPublicationProbe) PublishRootedBankState(slot, _ uint64, _ *uint64) {
	p.root, p.bank = slot, nil
}
func (p *rpcExecutionPublicationProbe) SetRootedExecutionBank(bank *replay.ChainTipSnapshot) {
	p.bank = bank
}
