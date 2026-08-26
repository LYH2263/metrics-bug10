package metrics

import (
	"context"
	"time"
)

// Query reads rolled-up points for a series within [since, now].
func (c *Collector) Query(ctx context.Context, name string, labels map[string]string, since time.Time) (QueryResult, error) {
	if c.closed.Load() {
		return QueryResult{}, ErrClosed
	}
	if name == "" {
		return QueryResult{}, ErrInvalidSeries
	}
	if err := ctx.Err(); err != nil {
		return QueryResult{}, err
	}
	out, err := c.engine.Query(ctx, name, labels, since)
	if err != nil {
		return QueryResult{}, err
	}
	points := make([]Point, len(out.Points))
	for i, p := range out.Points {
		points[i] = Point{
			Timestamp: p.Timestamp,
			Sum:       p.Sum,
			Count:     p.Count,
			Min:       p.Min,
			Max:       p.Max,
			Avg:       p.Avg,
		}
	}
	return QueryResult{
		Series:  SeriesKey{Name: out.Name, Labels: out.Labels},
		Points:  points,
		Window:  out.Window,
		ShardID: out.ShardID,
	}, nil
}
