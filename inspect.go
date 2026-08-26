package metrics

import (
	"github.com/LYH2263/go-metrics/internal/pipeline"
)

// Inspect previews series cardinality and ring occupancy without mutating.
func (c *Collector) Inspect(name string, labels map[string]string) (pipeline.Decision, error) {
	return c.engine.Inspect(name, labels)
}
