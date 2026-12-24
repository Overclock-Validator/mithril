package rpcserver

import (
	"context"
	"slices"
	"sync"

	"github.com/Overclock-Validator/mithril/pkg/alpenglow"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
	"github.com/mr-tron/base58"
)

type GetVatActiveSetRankMapResp struct {
	Context GetAccountInfoRespContext `json:"context"`
	Value   *VatActiveSetRankMap      `json:"value"`
}

type VatActiveSetRankMap struct {
	Epoch      uint64         `json:"epoch"`
	TotalStake uint64         `json:"totalStake"`
	Validators []VatValidator `json:"validators"`
}

type VatValidator struct {
	Rank                uint16 `json:"rank"`
	VotePubkey          string `json:"votePubkey"`
	NodePubkey          string `json:"nodePubkey"`
	BLSPubkeyCompressed string `json:"blsPubkeyCompressed"`
	Stake               uint64 `json:"stake"`
}

func (server *RpcServer) GetVatActiveSetRankMap(ctx context.Context, p jsonrpc.RawParams) (GetVatActiveSetRankMapResp, error) {
	var resp GetVatActiveSetRankMapResp
	params, err := decodeParams(p)
	if err != nil || len(params) < 1 || len(params) > 2 {
		return resp, &InvalidParamsError{Message: "getVatActiveSetRankMap requires a slot and optional config"}
	}
	slot, err := rpcUint64(params[0], "slot")
	if err != nil {
		return resp, err
	}
	conf, config, err := parseCommitmentConfig(params, 1)
	if err != nil {
		return resp, err
	}
	for key := range config {
		if key != "identity" && key != "minContextSlot" {
			return resp, &InvalidParamsError{Message: "getVatActiveSetRankMap accepts only identity and minContextSlot"}
		}
	}
	identity, isString := config["identity"].(string)
	if config["identity"] != nil {
		if !isString || len(identity) > 44 {
			return resp, &InvalidParamsError{Message: "invalid identity"}
		}
		if _, err := solana.PublicKeyFromBase58(identity); err != nil {
			return resp, &InvalidParamsError{Message: "invalid identity"}
		}
	}
	if err := acquireTransportQueryResponse(ctx); err != nil {
		return resp, err
	}
	err = server.readView(ctx, conf, func(r *bankview.Read) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if server.epochSchedule == nil || server.epochSchedule.SlotsPerEpoch == 0 || r.View.ConsensusStakes.Empty() {
			return bankview.ErrNotReady
		}
		resp = GetVatActiveSetRankMapResp{Context: accountContext(r.View.Slot)}
		snapshot, ok := r.View.ConsensusStakes.Snapshot(server.epochSchedule.GetEpoch(slot))
		if !ok {
			return nil // The finalized bank does not retain this epoch.
		}
		ranks, err := server.vatRanks.get(ctx, snapshot)
		if err != nil {
			return err
		}
		if identity != "" {
			all := ranks.Validators
			ranks.Validators = []VatValidator{}
			for _, validator := range all {
				if validator.NodePubkey == identity {
					ranks.Validators = []VatValidator{validator}
					break
				}
			}
		} else {
			ranks.Validators = slices.Clone(ranks.Validators)
		}
		resp.Value = &ranks
		return nil
	})
	if err != nil {
		return GetVatActiveSetRankMapResp{}, err
	}
	return resp, nil
}

// BLS key validation is expensive. Cache by immutable generation, never
// on replay. A fork switch can replace the stakes without changing the epoch.
type vatRankCache struct {
	mu   sync.Mutex
	maps map[uint64]*VatActiveSetRankMap
}

func (c *vatRankCache) get(ctx context.Context, s epochstakes.Snapshot) (VatActiveSetRankMap, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return VatActiveSetRankMap{}, err
	}
	ranks, seen := c.maps[s.Generation]
	if !seen {
		if c.maps == nil || len(c.maps) >= 6 {
			c.maps = make(map[uint64]*VatActiveSetRankMap)
		}
		ranks = buildVatRanks(s)
		c.maps[s.Generation] = ranks
	}
	if ranks == nil {
		return VatActiveSetRankMap{}, bankview.ErrNotReady
	}
	return *ranks, ctx.Err()
}

func buildVatRanks(s epochstakes.Snapshot) *VatActiveSetRankMap {
	// Checkpoints can include zero-weight and unregistered votes. Only
	// positive BLS candidates count towards the admission limit.
	candidates := make(map[solana.PublicKey]uint64, min(len(s.Stakes), alpenglow.MaximumVATValidators))
	for vote, stake := range s.Stakes {
		if stake == 0 {
			continue
		}
		meta := s.VoteAccounts[vote]
		if meta == nil {
			return nil // incomplete historical metadata
		}
		if meta.BlsPubkeyCompressed != nil {
			if len(candidates) == alpenglow.MaximumVATValidators {
				return nil // never truncate the rank map
			}
			candidates[vote] = stake
		}
	}
	set, err := alpenglow.BuildValidatorSet(s.Epoch, candidates, s.VoteAccounts, s.TotalStake)
	if err != nil {
		return nil
	}
	ranks := &VatActiveSetRankMap{Epoch: s.Epoch, TotalStake: set.TotalStake, Validators: make([]VatValidator, len(set.Validators))}
	for i, v := range set.Validators {
		ranks.Validators[i] = VatValidator{
			Rank: v.Rank, VotePubkey: v.VoteAccount.String(), NodePubkey: v.NodePubkey.String(),
			BLSPubkeyCompressed: base58.Encode(v.BlsPubkeyCompressed[:]), Stake: v.Stake,
		}
	}
	return ranks
}
