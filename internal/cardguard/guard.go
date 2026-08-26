package cardguard

import (
	"errors"
	"sync"

	"github.com/LYH2263/go-metrics/internal/labels"
)

var ErrLimit = errors.New("cardguard: cardinality limit exceeded")

// Registry tracks unique series fingerprints.
type Registry struct {
	mu   sync.RWMutex
	seen map[string]struct{}
}

// NewRegistry creates empty registry.
func NewRegistry() *Registry {
	return &Registry{seen: make(map[string]struct{})}
}

// Register admits fingerprint if under limit enforced by Limiter.
func (r *Registry) Register(fp string) (newSeries bool, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.seen[fp]; ok {
		return false, nil
	}
	r.seen[fp] = struct{}{}
	return true, nil
}

// Count returns unique series count.
func (r *Registry) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.seen)
}

// Limiter wraps registry with max cardinality.
type Limiter struct {
	max int
	reg *Registry
}

// NewLimiter creates limiter with max unique series.
func NewLimiter(max int, reg *Registry) *Limiter {
	if max < 1 {
		max = 1024
	}
	return &Limiter{max: max, reg: reg}
}

// Admit checks cardinality before registering fingerprint.
func (l *Limiter) Admit(name string, lbl map[string]string) error {
	fp := labels.Fingerprint(name, lbl)
	l.reg.mu.Lock()
	defer l.reg.mu.Unlock()
	if _, ok := l.reg.seen[fp]; ok {
		return nil
	}
	if len(l.reg.seen) >= l.max {
		return ErrLimit
	}
	l.reg.seen[fp] = struct{}{}
	return nil
}

// Guard exposes registry + limiter for pipeline.
type Guard struct {
	lim *Limiter
	reg *Registry
}

// NewGuard creates cardinality guard.
func NewGuard(max int) *Guard {
	reg := NewRegistry()
	return &Guard{
		lim: NewLimiter(max, reg),
		reg: reg,
	}
}

// Admit validates series labels against cardinality budget.
func (g *Guard) Admit(name string, lbl map[string]string) error {
	return g.lim.Admit(name, lbl)
}

// SeriesCount returns current cardinality.
func (g *Guard) SeriesCount() int {
	return g.reg.Count()
}
