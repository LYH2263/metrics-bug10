package metrics

import "context"

// Export renders a Prometheus-compatible snapshot after rollup flush.
func (c *Collector) Export(ctx context.Context) (string, error) {
	if c.closed.Load() {
		return "", ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	out, err := c.engine.Export(ctx)
	if err != nil {
		return "", err
	}
	c.recordExported()
	return out, nil
}
