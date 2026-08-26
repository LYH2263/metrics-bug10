package pipeline

import "time"

// SampleInput is ingest payload for engine.
type SampleInput struct {
	Name      string
	Labels    map[string]string
	Value     float64
	Timestamp time.Time
}

// QueryOutput is rollup query result from engine.
type QueryOutput struct {
	Name    string
	Labels  map[string]string
	Points  []PointOutput
	Window  time.Duration
	ShardID int
}

// PointOutput is aggregated rollup bucket.
type PointOutput struct {
	Timestamp time.Time
	Sum       float64
	Count     int64
	Min       float64
	Max       float64
	Avg       float64
}
