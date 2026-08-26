package rollup

import (
	"sync"
	"time"

	"github.com/LYH2263/go-metrics/internal/ring"
)

// Stage holds rollup output for one window tier.
type Stage struct {
	mu      sync.RWMutex
	window  time.Duration
	buckets map[string][]Bucket
}

// NewStage creates rollup stage.
func NewStage(window time.Duration) *Stage {
	return &Stage{
		window:  window,
		buckets: make(map[string][]Bucket),
	}
}

// Apply folds segment samples into stage buckets.
func (s *Stage) Apply(seg *ring.Segment, agg *Aggregator) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, key := range seg.Keys() {
		b := agg.Fold(seg, key)
		if len(b) == 0 {
			continue
		}
		s.buckets[key] = append(s.buckets[key], b...)
	}
}

// Rollback clears partial buckets for keys touched in failed run.
func (s *Stage) Rollback(keys []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, k := range keys {
		delete(s.buckets, k)
	}
}

// Read returns copy of buckets for key.
func (s *Stage) Read(key string) []Bucket {
	s.mu.RLock()
	defer s.mu.RUnlock()
	src := s.buckets[key]
	out := make([]Bucket, len(src))
	copy(out, src)
	return out
}

// Window returns stage window duration.
func (s *Stage) Window() time.Duration {
	return s.window
}

// Len returns number of series with rollup data.
func (s *Stage) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.buckets)
}
