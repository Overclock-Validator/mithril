package turbine

import "sync/atomic"

var footerCertHook atomic.Pointer[func(slot uint64, shredVersion uint16, skipRaw, notarRaw, finalRaw []byte)]
var footerVotePrecomputeHook atomic.Pointer[func(slot, parentSlot uint64, shredVersion uint16, producerTimeNanos int64, skipRaw, notarRaw, finalRaw []byte)]

// SetFooterCertHook installs fn to receive raw footer certificates as soon as a
// block footer is decoded (either from early closed-batch prefetch or during
// slot completion decode), before signature verification and block emission.
// Passing nil removes the hook.
func SetFooterCertHook(fn func(slot uint64, shredVersion uint16, skipRaw, notarRaw, finalRaw []byte)) {
	if fn == nil {
		footerCertHook.Store(nil)
		return
	}
	footerCertHook.Store(&fn)
}

// SetFooterVotePrecomputeHook installs fn to trigger background vote-reward
// precomputation as soon as a block footer with producer timestamp is decoded.
// Passing nil removes the hook.
func SetFooterVotePrecomputeHook(fn func(slot, parentSlot uint64, shredVersion uint16, producerTimeNanos int64, skipRaw, notarRaw, finalRaw []byte)) {
	if fn == nil {
		footerVotePrecomputeHook.Store(nil)
		return
	}
	footerVotePrecomputeHook.Store(&fn)
}

func notifyFooterCert(slot uint64, shredVersion uint16, footer *BlockFooter) {
	if footer == nil || (len(footer.SkipRewardCert) == 0 && len(footer.NotarRewardCert) == 0 && len(footer.BlockFinalCert) == 0) {
		return
	}
	if hook := footerCertHook.Load(); hook != nil {
		(*hook)(slot, shredVersion, footer.SkipRewardCert, footer.NotarRewardCert, footer.BlockFinalCert)
	}
}

func notifyFooterVotePrecompute(slot, parentSlot uint64, shredVersion uint16, footer *BlockFooter) {
	if footer == nil || footer.BlockProducerTimeNanos <= 0 || parentSlot == 0 {
		return
	}
	if len(footer.SkipRewardCert) == 0 && len(footer.NotarRewardCert) == 0 && len(footer.BlockFinalCert) == 0 {
		return
	}
	if hook := footerVotePrecomputeHook.Load(); hook != nil {
		(*hook)(slot, parentSlot, shredVersion, int64(footer.BlockProducerTimeNanos), footer.SkipRewardCert, footer.NotarRewardCert, footer.BlockFinalCert)
	}
}
