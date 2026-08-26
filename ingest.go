package metrics

import (
	"context"
	"errors"

	"github.com/LYH2263/go-metrics/internal/cardguard"
	"github.com/LYH2263/go-metrics/internal/pipeline"
)

// Ingest writes a sample through cardinality guard into the ring TSDB head buffer.
func (c *Collector) Ingest(ctx context.Context, sample Sample) error {
	if c.closed.Load() {
		return ErrClosed
	}
	if sample.Name == "" {
		return ErrInvalidSeries
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := c.engine.AdmitSeries(sample.Name, sample.Labels); err != nil {
		c.recordRejected()
		if errors.Is(err, cardguard.ErrLimit) {
			return ErrCardinality
		}
		return err
	}
	shardID := c.engine.ShardFor(sample.Name, sample.Labels)
	err := c.engine.Ingest(ctx, pipeline.SampleInput{
		Name:      sample.Name,
		Labels:    sample.Labels,
		Value:     sample.Value,
		Timestamp: sample.Timestamp,
	})
	if err != nil {
		return c.wrapRingErr("ingest", err)
	}
	c.recordIngested(shardID)
	return nil
}
