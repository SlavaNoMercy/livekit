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
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	"github.com/livekit/protocol/rpc"
	"github.com/livekit/psrpc"
	"github.com/livekit/psrpc/pkg/middleware/otelpsrpc"

	"github.com/livekit/livekit-server/pkg/telemetry"
)

type IOInfoService struct {
	ioServer rpc.IOInfoServer

	es        EgressStore
	is        IngressStore
	ss        SIPStore
	telemetry telemetry.TelemetryService

	shutdown    chan struct{}
	stopOnce    sync.Once
	opMu        sync.Mutex
	stopping    bool
	activeOps   sync.WaitGroup
	poolCleanup func()
}

func (s *IOInfoService) beginStoreOperation() bool {
	s.opMu.Lock()
	defer s.opMu.Unlock()
	if s.stopping {
		return false
	}
	s.activeOps.Add(1)
	return true
}

func (s *IOInfoService) endStoreOperation() { s.activeOps.Done() }

func NewIOInfoService(
	bus psrpc.MessageBus,
	es EgressStore,
	is IngressStore,
	ss SIPStore,
	ts telemetry.TelemetryService,
) (*IOInfoService, error) {
	s := &IOInfoService{
		es:        es,
		is:        is,
		ss:        ss,
		telemetry: ts,
		shutdown:  make(chan struct{}),
	}

	if bus != nil {
		ioServer, err := rpc.NewIOInfoServer(s, bus,
			otelpsrpc.ServerOptions(otelpsrpc.Config{}),
		)
		if err != nil {
			if closer, ok := es.(interface{ Close() error }); ok {
				_ = closer.Close()
			}
			return nil, err
		}
		s.ioServer = ioServer
	}

	return s, nil
}

func (s *IOInfoService) Start() error {
	if s.es != nil {
		if rs, ok := s.es.(*RedisStore); ok {
			err := rs.Start()
			if err != nil {
				logger.Errorw("failed to start redis egress worker", err)
				return err
			}
		}
		if pg, ok := s.es.(interface{ CleanExpired(context.Context) error }); ok {
			if err := pg.CleanExpired(context.Background()); err != nil {
				if closer, ok := s.es.(interface{ Close() error }); ok {
					_ = closer.Close()
				}
				return err
			}
			go func() {
				ticker := time.NewTicker(30 * time.Minute)
				defer ticker.Stop()
				for {
					select {
					case <-s.shutdown:
						return
					case <-ticker.C:
						if err := pg.CleanExpired(context.Background()); err != nil {
							logger.Errorw("could not clean expired PostgreSQL egress state", err)
						}
					}
				}
			}()
		}
	}

	return nil
}

func (s *IOInfoService) Stop() {
	s.stopOnce.Do(func() {
		s.opMu.Lock()
		s.stopping = true
		s.opMu.Unlock()
		close(s.shutdown)
		if s.ioServer != nil {
			s.ioServer.Shutdown()
		}
		s.activeOps.Wait()
		if s.poolCleanup != nil {
			s.poolCleanup()
		} else if closer, ok := s.es.(interface{ Close() error }); ok {
			if err := closer.Close(); err != nil {
				logger.Errorw("could not close egress store", err)
			}
		}
	})
}

func (s *IOInfoService) CreateEgress(ctx context.Context, info *livekit.EgressInfo) (*emptypb.Empty, error) {
	if !s.beginStoreOperation() {
		return nil, ErrEgressNotConnected
	}
	defer s.endStoreOperation()
	if s.es == nil {
		return nil, ErrEgressNotConnected
	}

	// PostgreSQL start reservations already exist before worker RPC. Complete
	// those rows idempotently instead of treating the reservation as a duplicate.
	if pg, ok := s.es.(interface {
		CreateEgress(context.Context, *livekit.EgressInfo) (bool, error)
	}); ok {
		created, err := pg.CreateEgress(ctx, info)
		if err != nil {
			return nil, err
		}
		if created && s.telemetry != nil {
			s.telemetry.EgressStarted(ctx, info)
		}
		return &emptypb.Empty{}, nil
	}
	// check if egress already exists to avoid duplicate EgressStarted event
	if _, err := s.es.LoadEgress(ctx, info.EgressId); err == nil {
		return &emptypb.Empty{}, nil
	}

	err := s.es.StoreEgress(ctx, info)
	if err != nil {
		logger.Errorw("could not update egress", err)
		return nil, err
	}

	if s.telemetry != nil {
		s.telemetry.EgressStarted(ctx, info)
	}

	return &emptypb.Empty{}, nil
}

func (s *IOInfoService) UpdateEgress(ctx context.Context, info *livekit.EgressInfo) (*emptypb.Empty, error) {
	if !s.beginStoreOperation() {
		return nil, ErrEgressNotConnected
	}
	defer s.endStoreOperation()
	if s.es == nil {
		return nil, ErrEgressNotConnected
	}

	if pg, ok := s.es.(interface {
		ApplyEgressUpdate(context.Context, *livekit.EgressInfo) (bool, bool, error)
	}); ok {
		accepted, changed, err := pg.ApplyEgressUpdate(ctx, info)
		if err != nil {
			logger.Errorw("could not update egress", err)
			return nil, err
		}
		if accepted && changed && s.telemetry != nil {
			emitEgressTelemetry(ctx, s.telemetry, info)
		}
		return &emptypb.Empty{}, nil
	}
	err := s.es.UpdateEgress(ctx, info)
	if err != nil {
		logger.Errorw("could not update egress", err)
		return nil, err
	}

	switch info.Status {
	case livekit.EgressStatus_EGRESS_ACTIVE,
		livekit.EgressStatus_EGRESS_ENDING:
		s.telemetry.EgressUpdated(ctx, info)

	case livekit.EgressStatus_EGRESS_COMPLETE,
		livekit.EgressStatus_EGRESS_FAILED,
		livekit.EgressStatus_EGRESS_ABORTED,
		livekit.EgressStatus_EGRESS_LIMIT_REACHED:
		s.telemetry.EgressEnded(ctx, info)
	}

	return &emptypb.Empty{}, nil
}

func emitEgressTelemetry(ctx context.Context, t telemetry.TelemetryService, info *livekit.EgressInfo) {
	switch info.Status {
	case livekit.EgressStatus_EGRESS_ACTIVE, livekit.EgressStatus_EGRESS_ENDING:
		t.EgressUpdated(ctx, info)
	case livekit.EgressStatus_EGRESS_COMPLETE, livekit.EgressStatus_EGRESS_FAILED, livekit.EgressStatus_EGRESS_ABORTED, livekit.EgressStatus_EGRESS_LIMIT_REACHED:
		t.EgressEnded(ctx, info)
	}
}

func (s *IOInfoService) GetEgress(ctx context.Context, req *rpc.GetEgressRequest) (*livekit.EgressInfo, error) {
	if !s.beginStoreOperation() {
		return nil, ErrEgressNotConnected
	}
	defer s.endStoreOperation()
	if s.es == nil {
		return nil, ErrEgressNotConnected
	}

	info, err := s.es.LoadEgress(ctx, req.EgressId)
	if err != nil {
		logger.Errorw("failed to load egress", err)
		return nil, err
	}

	return info, nil
}

func (s *IOInfoService) ListEgress(ctx context.Context, req *livekit.ListEgressRequest) (*livekit.ListEgressResponse, error) {
	if !s.beginStoreOperation() {
		return nil, ErrEgressNotConnected
	}
	defer s.endStoreOperation()
	if s.es == nil {
		return nil, ErrEgressNotConnected
	}

	if req.EgressId != "" {
		info, err := s.es.LoadEgress(ctx, req.EgressId)
		if err != nil {
			logger.Errorw("failed to load egress", err)
			return nil, err
		}

		return &livekit.ListEgressResponse{Items: []*livekit.EgressInfo{info}}, nil
	}

	items, err := s.es.ListEgress(ctx, livekit.RoomName(req.RoomName), req.Active)
	if err != nil {
		logger.Errorw("failed to list egress", err)
		return nil, err
	}

	return &livekit.ListEgressResponse{Items: items}, nil
}

func (s *IOInfoService) UpdateMetrics(ctx context.Context, req *rpc.UpdateMetricsRequest) (*emptypb.Empty, error) {
	logger.Infow("received egress metrics",
		"egressID", req.Info.EgressId,
		"avgCpu", req.AvgCpuUsage,
		"maxCpu", req.MaxCpuUsage,
	)
	return &emptypb.Empty{}, nil
}

func (s *IOInfoService) UpdateSIPCallState(ctx context.Context, req *rpc.UpdateSIPCallStateRequest) (*emptypb.Empty, error) {
	// TODO: placeholder
	return &emptypb.Empty{}, nil
}

func (s *IOInfoService) RecordCallContext(context.Context, *rpc.RecordCallContextRequest) (*emptypb.Empty, error) {
	// TODO: placeholder
	return &emptypb.Empty{}, nil
}
