package features

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestContentID(t *testing.T) {
	var none *Features
	require.Nil(t, none.ContentID())
	a := NewFeaturesDefault()
	require.Nil(t, a.ContentID(), "a set nothing was set in has no ID, so nothing is cached under it")
	a.EnableFeature(AccountsLtHash, 0)
	id := a.ContentID()
	require.NotNil(t, id)
	clone := a.Clone()
	require.True(t, id == clone.ContentID())
	clone.EnableFeature(VirtualAddressSpaceAdjustments, 0)
	require.False(t, id == clone.ContentID())
	require.True(t, id == a.ContentID())

	b := NewFeaturesDefault()
	b.EnableFeature(AccountsLtHash, 0)
	require.False(t, a.ContentID() == b.ContentID(), "separate sets never share an ID")
}
