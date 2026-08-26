package rollup

import (
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/LYH2263/go-metrics/internal/ring"
)

var errStagePartial = errors.New("rollup: partial stage apply")

// Pipeline chains rollup stages over ring segments.
type Pipeline struct {
	stages   []*Stage
	agg      *Aggregator
	failNext atomic.Bool
}

// NewPipeline creates pipeline with given stage windows.
func NewPipeline(windows []time.Duration) *Pipeline {
	st := make([]*Stage, len(windows))
	for i, w := range windows {
		st[i] = NewStage(w)
	}
	win := time.Minute
	if len(windows) > 0 {
		win = windows[0]
	}
	return &Pipeline{stages: st, agg: NewAggregator(win)}
}

// Stages returns configured rollup stages.
func (p *Pipeline) Stages() []*Stage {
	return p.stages
}

// SetFailNext forces next RunRollup to fail after partial apply (tests).
func (p *Pipeline) SetFailNext() {
	p.failNext.Store(true)
}

// RunRollup processes segment through each stage with rollback on failure.
func (p *Pipeline) RunRollup(seg *ring.Segment) error {
	if seg == nil {
		return nil
	}
	keys := seg.Keys()
	if p.failNext.Swap(false) {
		for _, st := range p.stages {
			st.Apply(seg, p.agg)
		}
		for _, prev := range p.stages {
			prev.Rollback(keys)
		}
		return fmt.Errorf("rollup pipeline: %w", errStagePartial)
	}
	for _, st := range p.stages {
		st.Apply(seg, p.agg)
		if st.Len() == 0 && len(keys) > 0 {
			for _, prev := range p.stages {
				prev.Rollback(keys)
			}
			return fmt.Errorf("rollup pipeline: %w", errStagePartial)
		}
	}
	return nil
}

// Query reads final stage buckets for series key.
func (p *Pipeline) Query(key string) []Bucket {
	if len(p.stages) == 0 {
		return nil
	}
	return p.stages[len(p.stages)-1].Read(key)
}

// Ready reports whether rollup has data for key.
func (p *Pipeline) Ready(key string) bool {
	if len(p.stages) == 0 {
		return false
	}
	return len(p.stages[len(p.stages)-1].Read(key)) > 0
}
