package service

import (
	"github.com/livekit/protocol/rpc"
	"github.com/livekit/psrpc"
	"github.com/livekit/psrpc/pkg/middleware"
	"github.com/livekit/psrpc/pkg/middleware/otelpsrpc"
)

// newSingleAttemptEgressClient deliberately omits both retry interceptors used
// by rpc.NewEgressClient. It retains the shared bus and client observability.
func newSingleAttemptEgressClient(params rpc.ClientParams) (rpc.EgressInternalClient, error) {
	if params.Bus == nil {
		return nil, nil
	}
	var opts []psrpc.ClientOption
	if params.BufferSize != 0 {
		opts = append(opts, psrpc.WithClientChannelSize(params.BufferSize))
	}
	if params.Observer != nil {
		opts = append(opts, middleware.WithClientMetrics(params.Observer))
	}
	if params.Logger != nil {
		opts = append(opts, rpc.WithClientLogger(params.Logger))
	}
	opts = append(opts, otelpsrpc.ClientOptions(otelpsrpc.Config{TracerProvider: params.TracerProvider}))
	return rpc.NewEgressInternalClient(params.Bus, opts...)
}
