package app

import (
	"context"
	"time"
)

// runEvery calls fn after first (capped at interval), then once per interval,
// until ctx ends. It returns nil on cancellation. Timed jobs that must never
// stop Tekel (the reference check, the price report) share it.
func runEvery(ctx context.Context, first, interval time.Duration, fn func(context.Context)) error {
	select {
	case <-ctx.Done():
		return nil
	case <-time.After(min(first, interval)):
		fn(ctx)
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			fn(ctx)
		}
	}
}
