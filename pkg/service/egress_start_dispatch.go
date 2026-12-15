// Copyright 2026 LiveKit, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/livekit/psrpc"
)

type egressStartNoDispatchExhausted struct{ cause error }

func (e *egressStartNoDispatchExhausted) Error() string {
	return fmt.Sprintf("egress start was not dispatched after retries: %v", e.cause)
}
func (e *egressStartNoDispatchExhausted) Unwrap() error { return e.cause }

const (
	startEgressMaxAttempts = 3
	startEgressRetryWait   = 100 * time.Millisecond
)

// retryableStartEgressNoDispatch accepts only the two direct signals emitted
// before PSRPC grants a request to a worker. Do not broaden this to
// errors.Is(ErrNoResponse): wrappers can represent failures after dispatch.
func retryableStartEgressNoDispatch(err error) bool {
	if err == psrpc.ErrNoResponse {
		return true
	}
	var noSubscriber *psrpc.NoSubscriberError
	return errors.As(err, &noSubscriber)
}

func dispatchStartEgress(ctx context.Context, call func(context.Context) error, wait time.Duration) error {
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := call(ctx)
		if err == nil || !retryableStartEgressNoDispatch(err) {
			return err
		}
		if attempt >= startEgressMaxAttempts {
			return &egressStartNoDispatchExhausted{cause: err}
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
