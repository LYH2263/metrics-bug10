package metrics

import (
	"time"

	"github.com/LYH2263/go-metrics/internal/clock"
)

// Option configures a Collector.
type Option func(*Collector)

// WithClock overrides the time source.
func WithClock(c clock.Clock) Option {
	return func(col *Collector) {
		col.engine.SetClock(c)
	}
}

// WithRingSegments sets ring buffer segment count.
func WithRingSegments(n int) Option {
	return func(col *Collector) {
		col.engine.SetRingSegments(n)
	}
}

// WithSegmentCapacity limits samples per ring segment.
func WithSegmentCapacity(n int) Option {
	return func(col *Collector) {
		col.engine.SetSegmentCapacity(n)
	}
}

// WithCardinalityLimit sets max unique series labels.
func WithCardinalityLimit(n int) Option {
	return func(col *Collector) {
		col.engine.SetCardinalityLimit(n)
	}
}

// WithRollupInterval sets background rollup tick.
func WithRollupInterval(d time.Duration) Option {
	return func(col *Collector) {
		col.engine.SetRollupInterval(d)
	}
}

// WithRollupWindow sets default query/rollup window.
func WithRollupWindow(d time.Duration) Option {
	return func(col *Collector) {
		col.engine.SetRollupWindow(d)
	}
}
