package ring

import (
	"errors"
	"sync"
	"time"
)

var ErrFull = errors.New("ring: segment capacity exceeded")

// SamplePoint is stored inside ring segments.
type SamplePoint struct {
	Value     float64
	Timestamp time.Time
}

// Segment holds samples for one time window.
type Segment struct {
	mu       sync.RWMutex
	capacity int
	samples  map[string][]SamplePoint
}

// NewSegment creates a segment with per-series slice capacity hint.
func NewSegment(capacity int) *Segment {
	return &Segment{
		capacity: capacity,
		samples:  make(map[string][]SamplePoint),
	}
}

// Append adds a sample to series key within segment.
func (s *Segment) Append(key string, pt SamplePoint) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	list := s.samples[key]
	if len(list) >= s.capacity {
		return ErrFull
	}
	s.samples[key] = append(list, pt)
	return nil
}

// Read returns copy of samples for key.
func (s *Segment) Read(key string) []SamplePoint {
	s.mu.RLock()
	defer s.mu.RUnlock()
	src := s.samples[key]
	out := make([]SamplePoint, len(src))
	copy(out, src)
	return out
}

// Len returns total sample count in segment.
func (s *Segment) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := 0
	for _, v := range s.samples {
		n += len(v)
	}
	return n
}

// HasKey reports whether series exists in segment.
func (s *Segment) HasKey(key string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.samples[key]
	return ok
}

// Keys returns series keys present.
func (s *Segment) Keys() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]string, 0, len(s.samples))
	for k := range s.samples {
		out = append(out, k)
	}
	return out
}
