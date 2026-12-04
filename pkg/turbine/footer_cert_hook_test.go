package turbine

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSetFooterCertHook(t *testing.T) {
	defer SetFooterCertHook(nil)

	var gotSlot uint64
	var gotVer uint16
	var gotSkip, gotNotar, gotFinal []byte
	calls := 0
	SetFooterCertHook(func(slot uint64, shredVersion uint16, skipRaw, notarRaw, finalRaw []byte) {
		calls++
		gotSlot, gotVer = slot, shredVersion
		gotSkip, gotNotar, gotFinal = skipRaw, notarRaw, finalRaw
	})

	notifyFooterCert(42, 9, nil)
	notifyFooterCert(42, 9, &BlockFooter{})
	require.Equal(t, 0, calls)

	notifyFooterCert(42, 9, &BlockFooter{
		SkipRewardCert:  []byte{1},
		NotarRewardCert: []byte{2},
		BlockFinalCert:  []byte{3},
	})
	require.Equal(t, 1, calls)
	require.EqualValues(t, 42, gotSlot)
	require.EqualValues(t, 9, gotVer)
	require.Equal(t, []byte{1}, gotSkip)
	require.Equal(t, []byte{2}, gotNotar)
	require.Equal(t, []byte{3}, gotFinal)

	SetFooterCertHook(nil)
	notifyFooterCert(43, 9, &BlockFooter{SkipRewardCert: []byte{4}})
	require.Equal(t, 1, calls)
}
