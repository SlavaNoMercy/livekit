package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/livekit/livekit-server/pkg/rtc"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/rpc"
	"google.golang.org/protobuf/types/known/emptypb"
)

type startFlowStore struct {
	record            EgressIdempotencyRecord
	found             bool
	lookups, reserves int
}

func (s *startFlowStore) LookupEgressIdempotency(context.Context, string) (EgressIdempotencyRecord, bool, error) {
	s.lookups++
	return s.record, s.found, nil
}
func (s *startFlowStore) ReserveEgressIdempotency(_ context.Context, _ string, r EgressIdempotencyRecord) (EgressIdempotencyRecord, bool, error) {
	s.reserves++
	if s.found {
		return s.record, false, nil
	}
	s.record = r
	s.found = true
	return r, true, nil
}
func (s *startFlowStore) ReleaseEgressIdempotency(context.Context, string, string) error { return nil }
func (s *startFlowStore) CompleteEgressIdempotency(context.Context, string, time.Time) error {
	return nil
}

type startFlowIO struct {
	getErr error
	info   *livekit.EgressInfo
}

func (i *startFlowIO) CreateEgress(context.Context, *livekit.EgressInfo) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}
func (i *startFlowIO) GetEgress(context.Context, *rpc.GetEgressRequest) (*livekit.EgressInfo, error) {
	return i.info, i.getErr
}
func (i *startFlowIO) ListEgress(context.Context, *livekit.ListEgressRequest) (*livekit.ListEgressResponse, error) {
	return nil, nil
}
func (i *startFlowIO) CreateIngress(context.Context, *livekit.IngressInfo) (*rpc.CreateIngressResponse, error) {
	return nil, nil
}
func (i *startFlowIO) UpdateIngressState(context.Context, *rpc.UpdateIngressStateRequest) (*emptypb.Empty, error) {
	return nil, nil
}

type startFlowLauncher struct {
	preflightErr, startErr error
	starts                 int
}

func (l *startFlowLauncher) PreflightEgress(context.Context, *rpc.StartEgressRequest) error {
	return l.preflightErr
}
func (l *startFlowLauncher) StartEgress(context.Context, *rpc.StartEgressRequest) (*livekit.EgressInfo, error) {
	l.starts++
	return nil, l.startErr
}
func (*startFlowLauncher) StopEgress(context.Context, *livekit.StopEgressRequest) (*livekit.EgressInfo, error) {
	return nil, nil
}

var _ rtc.EgressLauncher = (*startFlowLauncher)(nil)

func startFlowContext() context.Context {
	return WithGrants(context.Background(), &auth.ClaimGrants{Video: &auth.VideoGrant{RoomRecord: true}}, "api-key")
}
func startFlowRequest() *livekit.StartEgressRequest {
	return &livekit.StartEgressRequest{RoomName: "room", IdempotencyKey: "key"}
}

func TestStartEgressChecksPermissionBeforeKeyStore(t *testing.T) {
	store := &startFlowStore{}
	s := &EgressService{idempotency: store}
	_, err := s.StartEgress(WithAPIKey(context.Background(), nil, "api-key"), startFlowRequest())
	if err == nil || store.lookups != 0 || store.reserves != 0 {
		t.Fatalf("err=%v lookups=%d reserves=%d", err, store.lookups, store.reserves)
	}
}

func TestStartEgressAuthorizedReplayDoesNotRevalidateRoomOrDispatch(t *testing.T) {
	req := startFlowRequest()
	fp, err := egressRequestFingerprint(req)
	if err != nil {
		t.Fatal(err)
	}
	store := &startFlowStore{found: true, record: EgressIdempotencyRecord{Fingerprint: fp, EgressID: "eg_existing"}}
	launcher := &startFlowLauncher{preflightErr: errors.New("room was removed")}
	io := &startFlowIO{info: &livekit.EgressInfo{EgressId: "eg_existing"}}
	s := &EgressService{idempotency: store, launcher: launcher, io: io}
	got, err := s.StartEgress(startFlowContext(), req)
	if err != nil || got.GetEgressId() != "eg_existing" || launcher.starts != 0 || store.reserves != 0 {
		t.Fatalf("info=%v err=%v starts=%d reserves=%d", got, err, launcher.starts, store.reserves)
	}
}

func TestStartEgressPreflightFailureDoesNotReserve(t *testing.T) {
	store := &startFlowStore{}
	launcher := &startFlowLauncher{preflightErr: errors.New("room missing")}
	s := &EgressService{idempotency: store, launcher: launcher, io: &startFlowIO{}}
	_, err := s.StartEgress(startFlowContext(), startFlowRequest())
	if err == nil || store.reserves != 0 || store.found || launcher.starts != 0 {
		t.Fatalf("err=%v reserves=%d found=%v starts=%d", err, store.reserves, store.found, launcher.starts)
	}
}

func TestStartEgressAmbiguousErrorRetainsKeyAndReplayDoesNotDispatch(t *testing.T) {
	store := &startFlowStore{}
	launcher := &startFlowLauncher{startErr: errors.New("worker response lost")}
	io := &startFlowIO{getErr: errors.New("still starting")}
	s := &EgressService{idempotency: store, launcher: launcher, io: io}
	ctx := startFlowContext()
	req := startFlowRequest()
	if _, err := s.StartEgress(ctx, req); err == nil {
		t.Fatal("expected ambiguous dispatch error")
	}
	if !store.found || store.reserves != 1 || launcher.starts != 1 {
		t.Fatalf("found=%v reserves=%d starts=%d", store.found, store.reserves, launcher.starts)
	}
	if _, err := s.StartEgress(ctx, req); err == nil {
		t.Fatal("expected starting response on replay")
	}
	if store.reserves != 1 || launcher.starts != 1 {
		t.Fatalf("replay dispatched again: reserves=%d starts=%d", store.reserves, launcher.starts)
	}
}
