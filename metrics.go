package metrics

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/LYH2263/go-metrics/internal/pipeline"
	"github.com/LYH2263/go-metrics/internal/ring"
)

// Collector coordinates Ring TSDB ingest, rollup, cardinality guard, and export.
type Collector struct {
	engine *pipeline.Engine
	mu     sync.RWMutex
	closed atomic.Bool
	stats  Stats
}

// New constructs a Collector with default pipeline wiring.
func New(opts ...Option) *Collector {
	eng := pipeline.New(pipeline.DefaultConfig())
	c := &Collector{engine: eng}
	for _, o := range opts {
		o(c)
	}
	c.engine.StartBackgroundRollup()
	return c
}

// Engine exposes the underlying orchestrator for diagnostics.
func (c *Collector) Engine() *pipeline.Engine {
	return c.engine
}

// wrapRingErr preserves sentinel errors for callers.
func (c *Collector) wrapRingErr(op string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ring.ErrFull) {
		return ErrRingFull
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return fmt.Errorf("metrics: %s: %w", op, err)
}

func (c *Collector) recordIngested(shardID int) {
	c.mu.Lock()
	c.stats.Ingested++
	c.mu.Unlock()
	_ = shardID
}

func (c *Collector) recordRejected() {
	c.mu.Lock()
	c.stats.Rejected++
	c.mu.Unlock()
}

func (c *Collector) recordRolledUp() {
	c.mu.Lock()
	c.stats.RolledUp++
	c.mu.Unlock()
}

func (c *Collector) recordExported() {
	c.mu.Lock()
	c.stats.Exported++
	c.mu.Unlock()
}

// StatsSnapshot returns a copy of counters.
func (c *Collector) StatsSnapshot() Stats {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.stats
}
