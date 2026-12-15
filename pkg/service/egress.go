// Copyright 2023 LiveKit, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/twitchtv/twirp"

	"github.com/livekit/protocol/egress"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	"github.com/livekit/protocol/rpc"
	"github.com/livekit/protocol/utils"
	"github.com/livekit/protocol/utils/guid"
	"github.com/livekit/psrpc"
	"github.com/livekit/psrpc/pkg/middleware"

	"github.com/livekit/livekit-server/pkg/rtc"
)

// How long and how often an RPC to a live egress or ingress is retried while
// nothing is subscribed for it, such as one that is starting or whose end is not
// recorded yet.
var (
	noSubscriberRetryTimeout  = 3 * time.Second
	noSubscriberRetryInterval = time.Second
)

type EgressService struct {
	launcher    rtc.EgressLauncher
	client      rpc.EgressClient
	io          IOClient
	roomService livekit.RoomService
	idempotency EgressIdempotencyStore
}

type egressLauncher struct {
	client      rpc.EgressClient
	startClient rpc.EgressInternalClient
	io          IOClient
	store       ServiceStore
	egressStore EgressStore
}

func NewEgressService(
	client rpc.EgressClient,
	launcher rtc.EgressLauncher,
	io IOClient,
	rs livekit.RoomService,
	idempotency EgressIdempotencyStore,
) *EgressService {
	return &EgressService{
		client:      client,
		io:          io,
		roomService: rs,
		launcher:    launcher,
		idempotency: idempotency,
	}
}

func NewEgressLauncher(client rpc.EgressClient, startClient rpc.EgressInternalClient, io IOClient, store ServiceStore, egressStore EgressStore) rtc.EgressLauncher {
	if client == nil {
		return nil
	}
	return &egressLauncher{
		client:      client,
		startClient: startClient,
		io:          io,
		store:       store,
		egressStore: egressStore,
	}
}

func (s *EgressService) StartEgress(ctx context.Context, req *livekit.StartEgressRequest) (*livekit.EgressInfo, error) {
	if req == nil || req.GetIdempotencyKey() == "" {
		return nil, twirp.NewError(twirp.InvalidArgument, "idempotency_key is required")
	}
	// Authorize every attempt before reading or creating the durable key. A key
	// is not an authorization grant and may outlive its room.
	if err := EnsureRecordPermission(ctx); err != nil {
		return nil, twirpAuthError(err)
	}
	sourceType, outputType := egress.GetTypes(&livekit.EgressInfo_Egress{Egress: req})
	fields := []any{"room", req.RoomName, "sourceType", sourceType, "outputType", outputType}
	defer func() { AppendLogFields(ctx, fields...) }()
	if s.idempotency == nil {
		return nil, ErrEgressNotConnected
	}
	apiKey := GetAPIKey(ctx)
	if apiKey == "" {
		return nil, twirpAuthError(ErrPermissionDenied)
	}
	fingerprint, err := egressRequestFingerprint(req)
	if err != nil {
		return nil, err
	}
	keyHash := egressIdempotencyKeyHash(apiKey, req.GetIdempotencyKey())
	if existing, found, err := s.idempotency.LookupEgressIdempotency(ctx, keyHash); err != nil {
		return nil, err
	} else if found {
		return s.replayEgressStart(ctx, existing, fingerprint)
	}
	egressID, idFromCtx := EgressID(ctx)
	if !idFromCtx {
		egressID = guid.New(utils.EgressPrefix)
		ctx = WithEgressID(ctx, egressID)
	}
	if !idFromCtx {
		fields = append(fields, "egressID", egressID)
	}
	startReq := &rpc.StartEgressRequest{EgressId: egressID, IdempotencyKey: req.GetIdempotencyKey(), Request: &rpc.StartEgressRequest_Egress{Egress: req}}
	if s.launcher == nil {
		return nil, ErrEgressNotConnected
	}
	if preflight, ok := s.launcher.(interface {
		PreflightEgress(context.Context, *rpc.StartEgressRequest) error
	}); ok {
		if err := preflight.PreflightEgress(ctx, startReq); err != nil {
			// A concurrent call may have reserved the key while this request was
			// checking the room. Let the atomic reservation remain the arbiter.
			if existing, found, lookupErr := s.idempotency.LookupEgressIdempotency(ctx, keyHash); lookupErr != nil {
				return nil, lookupErr
			} else if found {
				return s.replayEgressStart(ctx, existing, fingerprint)
			}
			return nil, err
		}
	}
	record := EgressIdempotencyRecord{
		Fingerprint: fingerprint,
		EgressID:    egressID,
	}
	var existing EgressIdempotencyRecord
	var created bool
	if store, ok := s.idempotency.(EgressStartReservationStore); ok {
		existing, created, err = store.ReserveEgressStart(ctx, keyHash, record, startReq)
	} else {
		existing, created, err = s.idempotency.ReserveEgressIdempotency(ctx, keyHash, record)
	}
	if err != nil {
		return nil, err
	}
	if !created {
		return s.replayEgressStart(ctx, existing, fingerprint)
	}
	var info *livekit.EgressInfo
	if prepared, ok := s.launcher.(interface {
		StartReservedEgress(context.Context, *rpc.StartEgressRequest) (*livekit.EgressInfo, error)
	}); ok {
		info, err = prepared.StartReservedEgress(ctx, startReq)
	} else {
		info, err = s.launcher.StartEgress(ctx, startReq)
	}
	if err != nil {
		var noDispatch *egressStartNoDispatchExhausted
		if errors.As(err, &noDispatch) {
			if failures, ok := s.idempotency.(EgressStartFailureStore); ok {
				if _, failErr := failures.FailEgressStartIfUnstarted(ctx, egressID, noDispatch.cause.Error(), time.Now()); failErr != nil {
					return nil, fmt.Errorf("start egress dispatch exhausted and failed to persist terminal state for %s: %w", egressID, failErr)
				}
			}
		}
		// The launcher RPC may have been accepted even when its response or
		// follow-up callback failed. Keep the key bound to this Egress ID so a
		// public replay can never dispatch a second worker request.
		return nil, err
	}
	return info, nil
}

func (s *EgressService) replayEgressStart(ctx context.Context, record EgressIdempotencyRecord, fingerprint string) (*livekit.EgressInfo, error) {
	if record.Fingerprint != fingerprint {
		return nil, twirp.NewError(twirp.InvalidArgument, "idempotency_key was already used with a different request")
	}
	info, err := s.io.GetEgress(ctx, &rpc.GetEgressRequest{EgressId: record.EgressID})
	if err != nil {
		return nil, twirp.NewError(twirp.Unavailable, "request with this idempotency_key is still starting")
	}
	return info, nil
}

func (s *EgressService) StartRoomCompositeEgress(ctx context.Context, req *livekit.RoomCompositeEgressRequest) (*livekit.EgressInfo, error) {
	fields := []any{
		"room", req.RoomName,
		"baseUrl", req.CustomBaseUrl,
		"outputType", egress.GetOutputType(req),
	}
	defer func() {
		AppendLogFields(ctx, fields...)
	}()

	egressID, idFromCtx := EgressID(ctx)
	ei, err := s.startEgress(ctx, &rpc.StartEgressRequest{
		EgressId: egressID,
		Request: &rpc.StartEgressRequest_RoomComposite{
			RoomComposite: req,
		},
	})
	if err != nil {
		return nil, err
	}
	if !idFromCtx {
		fields = append(fields, "egressID", ei.EgressId)
	}
	return ei, err
}

func (s *EgressService) StartWebEgress(ctx context.Context, req *livekit.WebEgressRequest) (*livekit.EgressInfo, error) {
	fields := []any{
		"url", req.Url,
		"outputType", egress.GetOutputType(req),
	}
	defer func() {
		AppendLogFields(ctx, fields...)
	}()
	egressID, idFromCtx := EgressID(ctx)
	ei, err := s.startEgress(ctx, &rpc.StartEgressRequest{
		EgressId: egressID,
		Request: &rpc.StartEgressRequest_Web{
			Web: req,
		},
	})
	if err != nil {
		return nil, err
	}
	if !idFromCtx {
		fields = append(fields, "egressID", ei.EgressId)
	}
	return ei, err
}

func (s *EgressService) StartParticipantEgress(ctx context.Context, req *livekit.ParticipantEgressRequest) (*livekit.EgressInfo, error) {
	fields := []any{
		"room", req.RoomName,
		"identity", req.Identity,
		"outputType", egress.GetOutputType(req),
	}
	defer func() {
		AppendLogFields(ctx, fields...)
	}()
	egressID, idFromCtx := EgressID(ctx)
	ei, err := s.startEgress(ctx, &rpc.StartEgressRequest{
		EgressId: egressID,
		Request: &rpc.StartEgressRequest_Participant{
			Participant: req,
		},
	})
	if err != nil {
		return nil, err
	}
	if !idFromCtx {
		fields = append(fields, "egressID", ei.EgressId)
	}
	return ei, err
}

func (s *EgressService) StartTrackCompositeEgress(ctx context.Context, req *livekit.TrackCompositeEgressRequest) (*livekit.EgressInfo, error) {
	fields := []any{
		"room", req.RoomName,
		"audioTrackID", req.AudioTrackId,
		"videoTrackID", req.VideoTrackId,
		"outputType", egress.GetOutputType(req),
	}
	defer func() {
		AppendLogFields(ctx, fields...)
	}()
	egressID, idFromCtx := EgressID(ctx)
	ei, err := s.startEgress(ctx, &rpc.StartEgressRequest{
		EgressId: egressID,
		Request: &rpc.StartEgressRequest_TrackComposite{
			TrackComposite: req,
		},
	})
	if err != nil {
		return nil, err
	}
	if !idFromCtx {
		fields = append(fields, "egressID", ei.EgressId)
	}
	return ei, err
}

func (s *EgressService) StartTrackEgress(ctx context.Context, req *livekit.TrackEgressRequest) (*livekit.EgressInfo, error) {
	fields := []any{"room", req.RoomName, "trackID", req.TrackId}
	if t := reflect.TypeOf(req.Output); t != nil {
		fields = append(fields, "outputType", t.String())
	}
	defer func() {
		AppendLogFields(ctx, fields...)
	}()
	egressID, idFromCtx := EgressID(ctx)
	ei, err := s.startEgress(ctx, &rpc.StartEgressRequest{
		EgressId: egressID,
		Request: &rpc.StartEgressRequest_Track{
			Track: req,
		},
	})
	if err != nil {
		return nil, err
	}
	if !idFromCtx {
		fields = append(fields, "egressID", ei.EgressId)
	}
	return ei, err
}

func (s *EgressService) startEgress(ctx context.Context, req *rpc.StartEgressRequest) (*livekit.EgressInfo, error) {
	if err := EnsureRecordPermission(ctx); err != nil {
		return nil, twirpAuthError(err)
	} else if s.launcher == nil {
		return nil, ErrEgressNotConnected
	}

	return s.launcher.StartEgress(ctx, req)
}

func (s *egressLauncher) StartEgress(ctx context.Context, req *rpc.StartEgressRequest) (*livekit.EgressInfo, error) {
	if err := s.PreflightEgress(ctx, req); err != nil {
		return nil, err
	}
	if pg, ok := s.egressStore.(interface {
		PrepareEgress(context.Context, *rpc.StartEgressRequest) error
	}); ok {
		if err := pg.PrepareEgress(ctx, req); err != nil {
			return nil, err
		}
	}
	return s.dispatchEgress(ctx, req)
}

func (s *egressLauncher) StartReservedEgress(ctx context.Context, req *rpc.StartEgressRequest) (*livekit.EgressInfo, error) {
	return s.dispatchEgress(ctx, req)
}

func (s *egressLauncher) dispatchEgress(ctx context.Context, req *rpc.StartEgressRequest) (*livekit.EgressInfo, error) {
	var info *livekit.EgressInfo
	var err error
	if s.startClient != nil {
		err = dispatchStartEgress(ctx, func(callCtx context.Context) error {
			var callErr error
			info, callErr = s.startClient.StartEgress(callCtx, "", req,
				psrpc.WithSelectionOpts(psrpc.SelectionOpts{MaximumAffinity: 1, AffinityTimeout: time.Second, ShortCircuitTimeout: 500 * time.Millisecond}),
			)
			return callErr
		}, startEgressRetryWait)
	} else {
		info, err = s.client.StartEgress(ctx, "", req)
	}
	if err != nil {
		return nil, err
	}
	_, err = s.io.CreateEgress(ctx, info)
	if err != nil {
		logger.Errorw("failed to create egress", err)
		if _, postgresMode := s.egressStore.(interface {
			PrepareEgress(context.Context, *rpc.StartEgressRequest) error
		}); postgresMode {
			return nil, err
		}
	}
	return info, nil
}

func (s *egressLauncher) PreflightEgress(ctx context.Context, req *rpc.StartEgressRequest) error {
	if s.client == nil {
		return ErrEgressNotConnected
	}

	// Ensure we have an Egress ID
	if req.EgressId == "" {
		req.EgressId = guid.New(utils.EgressPrefix)
	}

	if req.RoomId == "" {
		var roomName string
		switch v := req.Request.(type) {
		case *rpc.StartEgressRequest_RoomComposite:
			roomName = v.RoomComposite.RoomName
		case *rpc.StartEgressRequest_Web:
			// no room name
		case *rpc.StartEgressRequest_Participant:
			roomName = v.Participant.RoomName
		case *rpc.StartEgressRequest_TrackComposite:
			roomName = v.TrackComposite.RoomName
		case *rpc.StartEgressRequest_Track:
			roomName = v.Track.RoomName
		case *rpc.StartEgressRequest_Egress:
			roomName = v.Egress.RoomName
		}

		if roomName != "" {
			room, _, err := s.store.LoadRoom(ctx, livekit.RoomName(roomName), false)
			if err != nil {
				return err
			}
			req.RoomId = room.Sid
		}
	}
	return nil
}

type LayoutMetadata struct {
	Layout string `json:"layout"`
}

func (s *EgressService) UpdateLayout(ctx context.Context, req *livekit.UpdateLayoutRequest) (*livekit.EgressInfo, error) {
	AppendLogFields(ctx, "egressID", req.EgressId, "layout", req.Layout)
	if err := EnsureRecordPermission(ctx); err != nil {
		return nil, twirpAuthError(err)
	}

	info, err := s.io.GetEgress(ctx, &rpc.GetEgressRequest{EgressId: req.EgressId})
	if err != nil {
		return nil, err
	}

	metadata, err := json.Marshal(&LayoutMetadata{Layout: req.Layout})
	if err != nil {
		return nil, err
	}

	grants := GetGrants(ctx)
	grants.Video.Room = info.RoomName
	grants.Video.RoomAdmin = true

	_, err = s.roomService.UpdateParticipant(ctx, &livekit.UpdateParticipantRequest{
		Room:     info.RoomName,
		Identity: info.EgressId,
		Metadata: string(metadata),
	})
	if err != nil {
		return nil, err
	}

	return info, nil
}

func redactedStreamUrls(urls []string) []string {
	redacted := make([]string, len(urls))
	for i, u := range urls {
		redacted[i], _ = utils.RedactStreamKey(u)
	}
	return redacted
}

func (s *EgressService) UpdateStream(ctx context.Context, req *livekit.UpdateStreamRequest) (*livekit.EgressInfo, error) {
	AppendLogFields(ctx, "egressID", req.EgressId, "addUrls", redactedStreamUrls(req.AddOutputUrls), "removeUrls", redactedStreamUrls(req.RemoveOutputUrls))
	if err := EnsureRecordPermission(ctx); err != nil {
		return nil, twirpAuthError(err)
	}

	if s.client == nil {
		return nil, ErrEgressNotConnected
	}

	info, err := s.client.UpdateStream(ctx, req.EgressId, req)
	if err != nil {
		var loadErr error
		info, loadErr = s.io.GetEgress(ctx, &rpc.GetEgressRequest{EgressId: req.EgressId})
		if loadErr != nil {
			return nil, loadErr
		}

		switch info.Status {
		case livekit.EgressStatus_EGRESS_STARTING,
			livekit.EgressStatus_EGRESS_ACTIVE:
			return nil, err
		default:
			return nil, twirp.NewError(twirp.FailedPrecondition,
				fmt.Sprintf("egress with status %s cannot be updated", info.Status.String()))
		}
	}

	return info, nil
}

func (s *EgressService) ListEgress(ctx context.Context, req *livekit.ListEgressRequest) (*livekit.ListEgressResponse, error) {
	if req.RoomName != "" {
		AppendLogFields(ctx, "room", req.RoomName)
	}
	if err := EnsureRecordPermission(ctx); err != nil {
		return nil, twirpAuthError(err)
	}
	return s.io.ListEgress(ctx, req)
}

func (s *EgressService) StopEgress(ctx context.Context, req *livekit.StopEgressRequest) (info *livekit.EgressInfo, err error) {
	defer func() {
		if errors.Is(err, psrpc.ErrNoResponse) {
			// Do not map cases where the context times out to 503
			err = psrpc.ErrRequestTimedOut
		}
	}()

	AppendLogFields(ctx, "egressID", req.EgressId)
	if err := EnsureRecordPermission(ctx); err != nil {
		return nil, twirpAuthError(err)
	}

	// An egress that already ended has no server to receive the stop. Rather than
	// let psrpc retry that, check the egress, and retry only while it is still live.
	stopCtx := middleware.WithoutNoSubscriberRetry(ctx)
	deadline := time.Now().Add(noSubscriberRetryTimeout)
	for {
		info, err = s.launcher.StopEgress(stopCtx, req)
		if err == nil {
			return info, nil
		}

		var loadErr error
		info, loadErr = s.io.GetEgress(ctx, &rpc.GetEgressRequest{EgressId: req.EgressId})
		if loadErr != nil {
			return nil, loadErr
		}

		switch info.Status {
		case livekit.EgressStatus_EGRESS_STARTING,
			livekit.EgressStatus_EGRESS_ACTIVE:
			var nse *psrpc.NoSubscriberError
			if !errors.As(err, &nse) || time.Now().After(deadline) {
				return nil, err
			}
		default:
			return nil, twirp.NewError(twirp.FailedPrecondition,
				fmt.Sprintf("egress with status %s cannot be stopped", info.Status.String()))
		}

		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(noSubscriberRetryInterval):
		}
	}
}

func (s *egressLauncher) StopEgress(ctx context.Context, req *livekit.StopEgressRequest) (*livekit.EgressInfo, error) {
	if s.client == nil {
		return nil, ErrEgressNotConnected
	}
	return s.client.StopEgress(ctx, req.EgressId, req)
}
