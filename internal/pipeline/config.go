package pipeline

import "time"

// Config holds engine defaults.
type Config struct {
	RingSegments     int
	SegmentCapacity  int
	CardinalityLimit int
	RollupInterval   time.Duration
	RollupWindow     time.Duration
}

// DefaultConfig returns production-like defaults.
func DefaultConfig() Config {
	return Config{
		RingSegments:     8,
		SegmentCapacity:  4096,
		CardinalityLimit: 512,
		RollupInterval:   100 * time.Millisecond,
		RollupWindow:     time.Minute,
	}
}
