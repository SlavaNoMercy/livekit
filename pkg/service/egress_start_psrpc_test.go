package service

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/rpc"
	"github.com/livekit/psrpc"
	"github.com/livekit/psrpc/pkg/bus"
	"github.com/livekit/psrpc/pkg/bus/localbus"
	"google.golang.org/protobuf/proto"
)

type dropFirstEgressResponseBus struct {
	psrpc.MessageBus
	dropped atomic.Bool
}

func (b *dropFirstEgressResponseBus) Publish(ctx context.Context, channel bus.Channel, msg proto.Message) error {
	if msg.ProtoReflect().Descriptor().FullName() == "internal.Response" && b.dropped.CompareAndSwap(false, true) {
		return nil
	}
	return b.MessageBus.Publish(ctx, channel, msg)
}

type ackLossEgressHandler struct{ calls *atomic.Int32 }

func (h ackLossEgressHandler) StartEgress(context.Context, *rpc.StartEgressRequest) (*livekit.EgressInfo, error) {
	h.calls.Add(1)
	return &livekit.EgressInfo{EgressId: "eg_ack_loss", Status: livekit.EgressStatus_EGRESS_ACTIVE}, nil
}
func (ackLossEgressHandler) StartEgressAffinity(context.Context, *rpc.StartEgressRequest) float32 {
	return 1
}
func (ackLossEgressHandler) ListActiveEgress(context.Context, *rpc.ListActiveEgressRequest) (*rpc.ListActiveEgressResponse, error) {
	return &rpc.ListActiveEgressResponse{}, nil
}

func TestRawStartEgressDoesNotRedispatchAfterLostAck(t *testing.T) {
	base := localbus.New()
	b := &dropFirstEgressResponseBus{MessageBus: base}
	var calls atomic.Int32
	servers := make([]rpc.EgressInternalServer, 0, 2)
	for range 2 {
		s, err := rpc.NewEgressInternalServer(ackLossEgressHandler{calls: &calls}, b)
		if err != nil {
			t.Fatal(err)
		}
		if err = s.RegisterStartEgressTopic(""); err != nil {
			t.Fatal(err)
		}
		servers = append(servers, s)
	}
	defer func() {
		for _, s := range servers {
			s.Shutdown()
		}
	}()
	client, err := newSingleAttemptEgressClient(rpc.ClientParams{Bus: b})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx := context.Background()
	err = dispatchStartEgress(ctx, func(callCtx context.Context) error {
		_, callErr := client.StartEgress(callCtx, "", &rpc.StartEgressRequest{EgressId: "eg_ack_loss"}, psrpc.WithRequestTimeout(40*time.Millisecond), psrpc.WithSelectionOpts(psrpc.SelectionOpts{MaximumAffinity: 1, AffinityTimeout: time.Second, ShortCircuitTimeout: 500 * time.Millisecond}))
		return callErr
	}, time.Millisecond)
	if err == nil {
		t.Fatal("expected response timeout after deliberately dropping worker acknowledgement")
	}
	if calls.Load() != 1 {
		t.Fatalf("handler ran %d times after ambiguous acknowledgement", calls.Load())
	}
	time.Sleep(20 * time.Millisecond)
	if calls.Load() != 1 {
		t.Fatalf("handler was redispatched after ambiguous acknowledgement: %d", calls.Load())
	}
}
