package console

import (
	"net/http"
	"time"

	"github.com/LYH2263/go-metrics"
)

// Server hosts the metricsd management UI.
type Server struct {
	col    *metrics.Collector
	mux    *http.ServeMux
	addr   string
	server *http.Server
}

// NewServer binds collector to HTTP handlers.
func NewServer(col *metrics.Collector, addr string) *Server {
	s := &Server{col: col, mux: http.NewServeMux(), addr: addr}
	s.routes()
	s.server = &http.Server{
		Addr:              addr,
		Handler:           s.mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	return s
}

// ListenAndServe starts HTTP server.
func (s *Server) ListenAndServe() error {
	return s.server.ListenAndServe()
}

func (s *Server) routes() {
	s.mux.HandleFunc("/", s.handleIndex)
	s.mux.HandleFunc("/api/stats", s.handleStats)
	s.mux.HandleFunc("/api/ingest", s.handleIngest)
	s.mux.HandleFunc("/api/export", s.handleExport)
	s.mux.HandleFunc("/api/rollup", s.handleRollup)
	s.mux.HandleFunc("/api/cardinality", s.handleCardinality)
}
