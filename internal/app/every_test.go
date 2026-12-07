package app

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestRunEveryCallsFirstThenOnInterval(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Millisecond)
	defer cancel()
	var calls atomic.Int32
	if err := runEvery(ctx, time.Millisecond, 20*time.Millisecond, func(context.Context) { calls.Add(1) }); err != nil {
		t.Fatal(err)
	}
	// first call at ~1ms, then at ~21, ~41, ~61ms
	if n := calls.Load(); n < 2 || n > 5 {
		t.Errorf("calls = %d, want about 4", n)
	}
}

func TestRunEveryStopsBeforeFirstCall(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	if err := runEvery(ctx, time.Hour, time.Hour, func(context.Context) { called = true }); err != nil || called {
		t.Errorf("cancelled: err %v, called %v", err, called)
	}
}
