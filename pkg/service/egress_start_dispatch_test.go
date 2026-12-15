package service

import (
	"context"
	"testing"
	"time"

	"github.com/livekit/psrpc"
	"github.com/stretchr/testify/require"
)

func TestDispatchStartEgressRetriesOnlyNoDispatch(t *testing.T) {
	t.Run("local no response", func(t *testing.T) {
		calls := 0
		err := dispatchStartEgress(context.Background(), func(context.Context) error {
			calls++
			if calls == 1 {
				return psrpc.ErrNoResponse
			}
			return nil
		}, time.Nanosecond)
		require.NoError(t, err)
		require.Equal(t, 2, calls)
	})
	t.Run("broker no subscriber", func(t *testing.T) {
		calls := 0
		err := dispatchStartEgress(context.Background(), func(context.Context) error {
			calls++
			return psrpc.NewNoSubscriberError(time.Second)
		}, time.Nanosecond)
		require.ErrorAs(t, err, new(*psrpc.NoSubscriberError))
		require.Equal(t, startEgressMaxAttempts, calls)
	})
	for _, rejected := range []error{
		errorWrappedNoResponse{},
		psrpc.NewErrorf(psrpc.Unavailable, "worker unavailable"),
		psrpc.ErrRequestTimedOut,
		context.DeadlineExceeded,
	} {
		t.Run(rejected.Error(), func(t *testing.T) {
			calls := 0
			err := dispatchStartEgress(context.Background(), func(context.Context) error {
				calls++
				return rejected
			}, time.Nanosecond)
			require.Equal(t, rejected, err)
			require.Equal(t, 1, calls)
		})
	}
}

func TestDispatchStartEgressBackoffHonorsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	err := dispatchStartEgress(ctx, func(context.Context) error {
		calls++
		cancel()
		return psrpc.ErrNoResponse
	}, time.Hour)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, calls)
}

type errorWrappedNoResponse struct{}

func (errorWrappedNoResponse) Error() string { return "wrapped: " + psrpc.ErrNoResponse.Error() }
func (errorWrappedNoResponse) Unwrap() error { return psrpc.ErrNoResponse }
