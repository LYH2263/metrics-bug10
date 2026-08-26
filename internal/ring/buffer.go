package ring

import "sync"

// Buffer is a fixed-size ring of committed segments.
type Buffer struct {
	mu       sync.RWMutex
	segments []*Segment
	head     int
	count    int
}

// NewBuffer creates ring with n segment slots.
func NewBuffer(n int) *Buffer {
	if n < 1 {
		n = 8
	}
	return &Buffer{segments: make([]*Segment, n)}
}

// Push commits segment into ring, evicting oldest when full.
func (b *Buffer) Push(seg *Segment) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.segments[b.head] = seg
	b.head = (b.head + 1) % len(b.segments)
	if b.count < len(b.segments) {
		b.count++
	}
}

// Read walks segments from oldest to newest invoking fn.
func (b *Buffer) Read(fn func(*Segment)) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.count == 0 {
		return
	}
	start := b.head - b.count
	if start < 0 {
		start += len(b.segments)
	}
	for i := 0; i < b.count; i++ {
		idx := (start + i) % len(b.segments)
		if b.segments[idx] != nil {
			fn(b.segments[idx])
		}
	}
}

// Count returns number of live segments.
func (b *Buffer) Count() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.count
}
