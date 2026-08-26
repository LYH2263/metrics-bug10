package wait

import (
	"context"
	"time"
)

// Backoff sleeps with context cancellation checks between rollup retries.
type Backoff struct {
	min time.Duration
	max time.Duration
}

// NewBackoff creates backoff with min/max sleep.
func NewBackoff(min, max time.Duration) *Backoff {
	return &Backoff{min: min, max: max}
}

// Sleep waits min duration or until ctx is cancelled.
func (b *Backoff) Sleep(ctx context.Context) error {
	timer := time.NewTimer(b.min)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// SleepQuery waits during query rollup backfill respecting ctx.
func (b *Backoff) SleepQuery(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	timer := time.NewTimer(b.min)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
