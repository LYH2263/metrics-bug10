package console

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/LYH2263/go-metrics"
)

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	http.ServeFile(w, r, "console/static/index.html")
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	st := s.col.StatsSnapshot()
	_ = json.NewEncoder(w).Encode(st)
}

func (s *Server) handleIngest(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Query().Get("name")
	valStr := r.URL.Query().Get("value")
	v, _ := strconv.ParseFloat(valStr, 64)
	err := s.col.Ingest(r.Context(), metrics.Sample{
		Name:      name,
		Labels:    map[string]string{"host": "console"},
		Value:     v,
		Timestamp: time.Now(),
	})
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleExport(w http.ResponseWriter, r *http.Request) {
	out, err := s.col.Export(r.Context())
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	w.Header().Set("Content-Type", "text/plain")
	_, _ = w.Write([]byte(out))
}

func (s *Server) handleRollup(w http.ResponseWriter, r *http.Request) {
	err := s.col.Engine().RunRollup()
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleCardinality(w http.ResponseWriter, r *http.Request) {
	n := s.col.Engine().Guard().SeriesCount()
	_ = json.NewEncoder(w).Encode(map[string]int{"series": n})
}

// ExportCtx helper for tests.
func ExportCtx(col *metrics.Collector) (string, error) {
	return col.Export(context.Background())
}
