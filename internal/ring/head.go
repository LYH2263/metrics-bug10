package ring

import (
	"context"
	"sync"
)

// Head manages active segment and buffered writes before ring commit.
type Head struct {
	capacity int
	mu       sync.RWMutex
	active   *Segment
	buffer   map[string][]SamplePoint
	dirty    map[string]struct{}
}

// NewHead creates ring head with segment capacity.
func NewHead(capacity int) *Head {
	return &Head{
		capacity: capacity,
		active:   NewSegment(capacity),
		buffer:   make(map[string][]SamplePoint),
		dirty:    make(map[string]struct{}),
	}
}

// Append writes sample into head buffer respecting ctx cancellation.
func (h *Head) Append(ctx context.Context, key string, pt SamplePoint) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	list := h.buffer[key]
	if len(list) >= h.capacity {
		return ErrFull
	}
	h.buffer[key] = append(list, pt)
	h.dirty[key] = struct{}{}
	return nil
}

// MarkDirty flags series for flush.
func (h *Head) MarkDirty(key string) {
	h.mu.Lock()
	h.dirty[key] = struct{}{}
	h.mu.Unlock()
}

// DirtyLen returns pending dirty series count.
func (h *Head) DirtyLen() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.dirty)
}

// IsVisible reports whether key is readable without flush.
func (h *Head) IsVisible(key string) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.active.HasKey(key) {
		return true
	}
	_, inBuf := h.buffer[key]
	return !inBuf
}

// Flush moves buffered samples into active segment.
func (h *Head) Flush() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.flushLocked()
}

func (h *Head) flushLocked() {
	for k, pts := range h.buffer {
		for _, pt := range pts {
			_ = h.active.Append(k, pt)
		}
		delete(h.buffer, k)
	}
	for k := range h.dirty {
		delete(h.dirty, k)
	}
}

// FlushMarked commits only dirty buffered keys into active segment.
func (h *Head) FlushMarked() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for k := range h.dirty {
		if pts, ok := h.buffer[k]; ok {
			for _, pt := range pts {
				_ = h.active.Append(k, pt)
			}
			delete(h.buffer, k)
		}
		delete(h.dirty, k)
	}
}

// Commit rotates active segment into returned segment for ring push.
func (h *Head) Commit() *Segment {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.flushLocked()
	seg := h.active
	h.active = NewSegment(h.capacity)
	return seg
}

// InspectKey checks visibility in buffer vs active segment.
func (h *Head) InspectKey(key string) (inBuffer, inActive bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	_, inBuffer = h.buffer[key]
	inActive = h.active.HasKey(key)
	return inBuffer, inActive
}

// AllKeys returns union of buffer and active segment keys.
func (h *Head) AllKeys() []string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	seen := make(map[string]struct{})
	for k := range h.buffer {
		seen[k] = struct{}{}
	}
	for _, k := range h.active.Keys() {
		seen[k] = struct{}{}
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	return out
}

// ActiveLen returns committed sample count in active segment.
func (h *Head) ActiveLen() int {
	return h.active.Len()
}

// BufferLen returns buffered sample count.
func (h *Head) BufferLen() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	n := 0
	for _, v := range h.buffer {
		n += len(v)
	}
	return n
}
