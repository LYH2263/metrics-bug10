package export

import (
	"context"
	"fmt"
	"time"

	"github.com/LYH2263/go-metrics/internal/rollup"
)

// Prometheus renders text exposition format from rollup data.
type Prometheus struct {
	writer *Writer
}

// NewPrometheus creates prometheus exporter.
func NewPrometheus(w *Writer) *Prometheus {
	return &Prometheus{writer: w}
}

// Build fills snapshot from pipeline query keys after flush.
func (p *Prometheus) Build(ctx context.Context, pipe *rollup.Pipeline, keys []string, epoch uint64, now time.Time) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	p.writer.snap.Reset()
	for _, key := range keys {
		buckets := pipe.Query(key)
		if len(buckets) == 0 {
			continue
		}
		p.writer.WriteSeries("go_metrics_rollup", key, buckets)
	}
	if len(keys) > 0 && p.writer.snap.Render() == "" {
		return "", fmt.Errorf("export: snapshot stale before rollup visible")
	}
	p.writer.snap.MarkGenerated(epoch, now)
	return p.writer.snap.Render(), nil
}
