package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/LYH2263/go-metrics"
	"github.com/LYH2263/go-metrics/console"
)

func main() {
	addr := flag.String("addr", ":8234", "listen address")
	flag.Parse()
	col := metrics.New()
	defer col.Close()
	srv := console.NewServer(col, *addr)
	go func() {
		log.Printf("metricsd listening on %s", *addr)
		if err := srv.ListenAndServe(); err != nil {
			log.Fatal(err)
		}
	}()
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
	<-ch
}
