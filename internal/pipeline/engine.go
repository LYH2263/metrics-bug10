package pipeline

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/LYH2263/go-metrics/internal/cardguard"
	"github.com/LYH2263/go-metrics/internal/clock"
	"github.com/LYH2263/go-metrics/internal/export"
	"github.com/LYH2263/go-metrics/internal/labels"
	"github.com/LYH2263/go-metrics/internal/ring"
	"github.com/LYH2263/go-metrics/internal/rollup"
)

// Engine orchestrates ring TSDB, rollup pipeline, cardinality guard, and export.
type Engine struct {
	cfg    Config
	clock  clock.Clock
	ring   *ring.Buffer
	head   *ring.Head
	guard  *cardguard.Guard
	rollup *rollup.Pipeline
	export *export.Prometheus
	router *Router

	mu           sync.RWMutex
	epoch        uint64
	rollupCancel context.CancelFunc
	rollupWG     sync.WaitGroup
	rollupRun    atomic.Bool
	replicaFail  atomic.Bool
}

// New creates engine with subsystems wired.
func New(cfg Config) *Engine {
	snap := export.NewSnapshot()
	w := export.NewWriter(snap)
	e := &Engine{
		cfg:    cfg,
		clock:  clock.Real{},
		ring:   ring.NewBuffer(cfg.RingSegments),
		head:   ring.NewHead(cfg.SegmentCapacity),
		guard:  cardguard.NewGuard(cfg.CardinalityLimit),
		rollup: rollup.NewPipeline([]time.Duration{cfg.RollupWindow, cfg.RollupWindow * 5}),
		export: export.NewPrometheus(w),
		router: NewRouter(cfg.RingSegments),
	}
	return e
}

func (e *Engine) SetClock(clk clock.Clock) {
	if clk != nil {
		e.clock = clk
	}
}

func (e *Engine) SetRingSegments(n int) {
	if n > 0 {
		e.cfg.RingSegments = n
		e.ring = ring.NewBuffer(n)
		e.router = NewRouter(n)
	}
}

func (e *Engine) SetSegmentCapacity(n int) {
	if n > 0 {
		e.cfg.SegmentCapacity = n
		e.head = ring.NewHead(n)
	}
}

func (e *Engine) SetCardinalityLimit(n int) {
	if n > 0 {
		e.cfg.CardinalityLimit = n
		e.guard = cardguard.NewGuard(n)
	}
}

func (e *Engine) SetRollupInterval(d time.Duration) {
	if d > 0 {
		e.cfg.RollupInterval = d
	}
}

func (e *Engine) SetRollupWindow(d time.Duration) {
	if d > 0 {
		e.cfg.RollupWindow = d
		e.rollup = rollup.NewPipeline([]time.Duration{d, d * 5})
	}
}

func (e *Engine) Clock() clock.Clock { return e.clock }

func (e *Engine) ShardFor(name string, lbl map[string]string) int {
	return e.router.ShardID(labels.Fingerprint(name, lbl))
}

func (e *Engine) Head() *ring.Head { return e.head }

func (e *Engine) Guard() *cardguard.Guard { return e.guard }

func (e *Engine) Rollup() *rollup.Pipeline { return e.rollup }

// SetRollupFailNext forces next rollup sync to fail after partial apply.
func (e *Engine) SetRollupFailNext() {
	e.rollup.SetFailNext()
}

func (e *Engine) Epoch() uint64 { return atomic.LoadUint64(&e.epoch) }

// AdmitSeries checks cardinality guard before ingest.
func (e *Engine) AdmitSeries(name string, lbl map[string]string) error {
	if err := e.guard.Admit(name, lbl); err != nil {
		if errors.Is(err, cardguard.ErrLimit) {
			return cardguard.ErrLimit
		}
		return err
	}
	return nil
}

// Ingest appends sample into ring head buffer.
func (e *Engine) Ingest(ctx context.Context, sample SampleInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	key := labels.Fingerprint(sample.Name, sample.Labels)
	ts := sample.Timestamp
	if ts.IsZero() {
		ts = e.clock.Now()
	}
	pt := ring.SamplePoint{Value: sample.Value, Timestamp: ts}
	if err := e.head.Append(ctx, key, pt); err != nil {
		return err
	}
	e.head.MarkDirty(key)
	return nil
}

// Decision describes inspect outcome.
type Decision struct {
	ShardID     int
	InBuffer    bool
	InRing      bool
	RollupReady bool
	SeriesCount int
}

// Inspect previews series state across layers.
func (e *Engine) Inspect(name string, lbl map[string]string) (Decision, error) {
	key := labels.Fingerprint(name, lbl)
	inBuf, inActive := e.head.InspectKey(key)
	return Decision{
		ShardID:     e.ShardFor(name, lbl),
		InBuffer:    inBuf,
		InRing:      inActive || e.ring.Count() > 0,
		RollupReady: e.rollup.Ready(key),
		SeriesCount: e.guard.SeriesCount(),
	}, nil
}

// Query reads rollup points since timestamp.
func (e *Engine) Query(ctx context.Context, name string, lbl map[string]string, since time.Time) (QueryOutput, error) {
	if err := ctx.Err(); err != nil {
		return QueryOutput{}, err
	}
	key := labels.Fingerprint(name, lbl)
	buckets := e.rollup.Query(key)
	points := make([]PointOutput, 0, len(buckets))
	for i, b := range buckets {
		points = append(points, PointOutput{
			Timestamp: since.Add(time.Duration(i) * e.cfg.RollupWindow),
			Sum:       b.Sum,
			Count:     b.Count,
			Min:       b.Min,
			Max:       b.Max,
			Avg:       b.Avg(),
		})
	}
	return QueryOutput{
		Name:    name,
		Labels:  labels.Clone(lbl),
		Points:  points,
		Window:  e.cfg.RollupWindow,
		ShardID: e.ShardFor(name, lbl),
	}, nil
}

// Export builds prometheus snapshot after rollup flush.
func (e *Engine) Export(ctx context.Context) (string, error) {
	e.head.FlushMarked()
	_ = e.syncRollup()
	keys := e.collectKeys()
	return e.export.Build(ctx, e.rollup, keys, e.Epoch(), e.clock.Now())
}

func (e *Engine) collectKeys() []string {
	seen := make(map[string]struct{})
	for _, k := range e.head.AllKeys() {
		seen[k] = struct{}{}
	}
	e.ring.Read(func(seg *ring.Segment) {
		for _, k := range seg.Keys() {
			seen[k] = struct{}{}
		}
	})
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	return out
}

// StartBackgroundRollup launches periodic rollup tick.
func (e *Engine) StartBackgroundRollup() {
	if e.rollupRun.Swap(true) {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	e.rollupCancel = cancel
	e.rollupWG.Add(1)
	go func() {
		defer e.rollupWG.Done()
		ticker := time.NewTicker(e.cfg.RollupInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = e.RunRollup()
			}
		}
	}()
}

// StopBackgroundRollup cancels background rollup goroutine.
func (e *Engine) StopBackgroundRollup() {
	if e.rollupCancel != nil {
		e.rollupCancel()
	}
	e.rollupWG.Wait()
	e.rollupRun.Store(false)
}

// FlushAll commits head and pushes segment into ring.
func (e *Engine) FlushAll() {
	e.head.Flush()
	seg := e.head.Commit()
	if seg != nil && seg.Len() > 0 {
		e.ring.Push(seg)
	}
}

// RunRollup executes rollup pipeline sync path.
func (e *Engine) RunRollup() error {
	return e.syncRollup()
}

// SetReplicaFailNext simulates export replica failure for tests.
func (e *Engine) SetReplicaFailNext() {
	e.replicaFail.Store(true)
}

var errSyncPartial = errors.New("pipeline: partial rollup sync")
