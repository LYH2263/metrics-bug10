package rollup

import (
	"math"
	"time"

	"github.com/LYH2263/go-metrics/internal/ring"
)

// Bucket aggregates samples inside a window.
type Bucket struct {
	Sum   float64
	Count int64
	Min   float64
	Max   float64
}

// Aggregator folds sample points into buckets keyed by truncated timestamp.
type Aggregator struct {
	window time.Duration
}

// NewAggregator creates rollup aggregator for window duration.
func NewAggregator(window time.Duration) *Aggregator {
	return &Aggregator{window: window}
}

// Fold aggregates points from segment keys into buckets.
func (a *Aggregator) Fold(seg *ring.Segment, key string) []Bucket {
	pts := seg.Read(key)
	if len(pts) == 0 {
		return nil
	}
	buckets := make(map[int64]*Bucket)
	for _, pt := range pts {
		slot := pt.Timestamp.Truncate(a.window).Unix()
		b, ok := buckets[slot]
		if !ok {
			b = &Bucket{Min: pt.Value, Max: pt.Value}
			buckets[slot] = b
		}
		b.Sum += pt.Value
		b.Count++
		if pt.Value < b.Min {
			b.Min = pt.Value
		}
		if pt.Value > b.Max {
			b.Max = pt.Value
		}
	}
	out := make([]Bucket, 0, len(buckets))
	for _, b := range buckets {
		out = append(out, *b)
	}
	return out
}

// Avg returns average or NaN when empty.
func (b Bucket) Avg() float64 {
	if b.Count == 0 {
		return math.NaN()
	}
	return b.Sum / float64(b.Count)
}
