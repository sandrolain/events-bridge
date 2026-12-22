package message

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPermanentNilStaysNil(t *testing.T) {
	require.Nil(t, Permanent(nil))
	require.False(t, IsPermanent(nil))
}

func TestPermanentKeepsMessageAndWrappedError(t *testing.T) {
	base := errors.New("bad payload")
	err := Permanent(base)

	require.EqualError(t, err, "bad payload")
	require.True(t, IsPermanent(err))
	require.ErrorIs(t, err, base)
	require.False(t, IsPermanent(base))
}

func TestIsPermanentSeesThroughWrapping(t *testing.T) {
	base := errors.New("oversized")
	wrapped := fmt.Errorf("runner failed: %w", Permanent(base))

	require.True(t, IsPermanent(wrapped))
	require.ErrorIs(t, wrapped, base)
	require.EqualError(t, wrapped, "runner failed: oversized")
}

func TestPermanentOfWrappedErrorKeepsChain(t *testing.T) {
	base := errors.New("root")
	err := Permanent(fmt.Errorf("context: %w", base))

	require.True(t, IsPermanent(err))
	require.ErrorIs(t, err, base)
	require.EqualError(t, err, "context: root")
}
