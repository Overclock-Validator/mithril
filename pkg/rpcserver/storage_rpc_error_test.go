package rpcserver

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/stretchr/testify/require"
)

func TestRPCStorageReadError(t *testing.T) {
	diagnostic := errors.New("driver diagnostic")
	require.EqualError(t, rpcStorageReadError(diagnostic), "storage read failed")
	require.Nil(t, rpcStorageReadError(nil))
	for _, status := range []error{context.Canceled, context.DeadlineExceeded, accountsdb.ErrNoAccount, accountsdb.ErrAccountDataLimit} {
		err := errors.Join(fmt.Errorf("read: %w", status), diagnostic)
		require.Equal(t, status, rpcStorageReadError(err, accountsdb.ErrNoAccount, accountsdb.ErrAccountDataLimit))
	}
}
