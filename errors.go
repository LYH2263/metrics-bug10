package metrics

import "errors"

var (
	ErrClosed          = errors.New("metrics: collector closed")
	ErrInvalidSeries   = errors.New("metrics: invalid series")
	ErrRingFull        = errors.New("metrics: ring segment capacity exceeded")
	ErrCardinality     = errors.New("metrics: cardinality limit exceeded")
	ErrRollupFailed    = errors.New("metrics: rollup pipeline failed")
	ErrExportStale     = errors.New("metrics: export snapshot stale")
)
