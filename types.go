package metrics

import "time"

// Sample is a single time-series datapoint.
type Sample struct {
	Name      string
	Labels    map[string]string
	Value     float64
	Timestamp time.Time
}

// SeriesKey identifies a metric series.
type SeriesKey struct {
	Name   string
	Labels map[string]string
}

// QueryResult holds rolled-up values for a range.
type QueryResult struct {
	Series  SeriesKey
	Points  []Point
	Window  time.Duration
	ShardID int
}

// Point is an aggregated rollup bucket.
type Point struct {
	Timestamp time.Time
	Sum       float64
	Count     int64
	Min       float64
	Max       float64
	Avg       float64
}

// Stats exposes collector counters.
type Stats struct {
	Ingested   int64
	Rejected   int64
	RolledUp   int64
	Exported   int64
	Series     int64
	Cardinality int64
}
