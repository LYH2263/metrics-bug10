package metrics_test

import (
	"context"
	"testing"
	"time"

	"github.com/LYH2263/go-metrics"
)

func TestBug10_CloseFlushesRing(t *testing.T) {
	col := metrics.New()
	col.Engine().StopBackgroundRollup()
	_ = col.Ingest(context.Background(), metrics.Sample{Name: "close", Labels: map[string]string{"k": "f"}, Value: 1, Timestamp: time.Now()})
	if err := col.Close(); err != nil {
		t.Fatal(err)
	}
	if col.Engine().RingCount() < 1 && col.Engine().ActiveSegmentLen() < 1 {
		t.Fatal("close should flush buffered entries into ring segments")
	}
}
