package pipeline

import (
	"fmt"
	"sync/atomic"
)

// syncRollup reconciles head buffer into ring and runs rollup pipeline.
func (e *Engine) syncRollup() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.head.FlushMarked()
	seg := e.head.Commit()
	if seg == nil || seg.Len() == 0 {
		return nil
	}
	if e.replicaFail.Swap(false) {
		return fmt.Errorf("pipeline sync: %w", errSyncPartial)
	}
	e.ring.Push(seg)
	if err := e.rollup.RunRollup(seg); err != nil {
		return err
	}
	atomic.AddUint64(&e.epoch, 1)
	e.router.MarkSynced()
	return nil
}

// Router maps fingerprint hash to logical shard id.
type Router struct {
	shards int
	synced atomic.Uint64
}

// NewRouter creates shard router.
func NewRouter(shards int) *Router {
	if shards < 1 {
		shards = 4
	}
	return &Router{shards: shards}
}

// ShardID returns stable shard for fingerprint.
func (r *Router) ShardID(fp string) int {
	var h uint32
	for i := 0; i < len(fp); i++ {
		h = h*31 + uint32(fp[i])
	}
	if r.shards == 0 {
		return 0
	}
	return int(h % uint32(r.shards))
}

// MarkSynced bumps router generation after successful rollup sync.
func (r *Router) MarkSynced() {
	r.synced.Add(1)
}

// Synced returns router sync generation.
func (r *Router) Synced() uint64 {
	return r.synced.Load()
}

// RingCount exposes ring segment count for diagnostics.
func (e *Engine) RingCount() int {
	return e.ring.Count()
}

// Visible reports head visibility for series key.
func (e *Engine) Visible(key string) bool {
	return e.head.IsVisible(key)
}

// ActiveSegmentLen returns samples in head active segment.
func (e *Engine) ActiveSegmentLen() int {
	return e.head.ActiveLen()
}
