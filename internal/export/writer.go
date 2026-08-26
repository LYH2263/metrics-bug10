package export

import (
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/LYH2263/go-metrics/internal/rollup"
)

// Snapshot holds export-ready rollup view.
type Snapshot struct {
	mu        sync.RWMutex
	lines     []string
	generated time.Time
	epoch     uint64
}

// NewSnapshot creates empty export snapshot.
func NewSnapshot() *Snapshot {
	return &Snapshot{}
}

// Reset clears snapshot lines.
func (s *Snapshot) Reset() {
	s.mu.Lock()
	s.lines = s.lines[:0]
	s.mu.Unlock()
}

// Append adds prometheus line.
func (s *Snapshot) Append(line string) {
	s.mu.Lock()
	s.lines = append(s.lines, line)
	s.mu.Unlock()
}

// Render returns joined export body.
func (s *Snapshot) Render() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return strings.Join(s.lines, "\n")
}

// MarkGenerated stamps snapshot time and epoch.
func (s *Snapshot) MarkGenerated(epoch uint64, now time.Time) {
	s.mu.Lock()
	s.generated = now
	s.epoch = epoch
	s.mu.Unlock()
}

// Epoch returns snapshot epoch.
func (s *Snapshot) Epoch() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.epoch
}

// Writer builds prometheus text from rollup pipeline.
type Writer struct {
	snap *Snapshot
}

// NewWriter creates export writer.
func NewWriter(snap *Snapshot) *Writer {
	return &Writer{snap: snap}
}

// WriteSeries formats rollup buckets for export.
func (w *Writer) WriteSeries(name, key string, buckets []rollup.Bucket) {
	for i, b := range buckets {
		line := fmt.Sprintf("%s{series=%q} %.6f %d", name, key, b.Avg(), i)
		w.snap.Append(line)
	}
}

// Snapshot returns underlying snapshot.
func (w *Writer) Snapshot() *Snapshot {
	return w.snap
}
