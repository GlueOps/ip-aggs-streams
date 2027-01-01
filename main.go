// ip-agg-streams counts requests per client IP over the last 24 hours and pushes the busiest IPs to Prometheus.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// stuckAfter is well above the longest normal pause of the main loop, a flush.
const stuckAfter = 5 * time.Minute

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	var urls []string
	for u := range strings.SplitSeq(os.Getenv("REMOTE_WRITE_URLS"), ",") {
		if u = strings.TrimSpace(u); u != "" {
			urls = append(urls, u)
		}
	}
	a := &app{
		brokers:    strings.Split(os.Getenv("KAFKA_BOOTSTRAP_SERVERS"), ","),
		pusher:     newPusher(urls, envOr("WINDOW_LABEL", "24h")),
		flushEvery: 30 * time.Second,
		pushEvery:  time.Minute,
	}
	a.alive()
	if a.brokers[0] == "" {
		slog.Error("KAFKA_BOOTSTRAP_SERVERS is empty")
		os.Exit(1)
	}
	slog.Info("starting", "brokers", a.brokers, "input", inputTopic, "state", stateTopic, "group", group,
		"remote_write_urls", urls)

	http.Handle("/metrics", promhttp.Handler())
	http.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		if time.Since(time.Unix(a.lastAlive.Load(), 0)) > stuckAfter {
			http.Error(w, "main loop is stuck", http.StatusServiceUnavailable)
		}
	})
	go func() {
		srv := &http.Server{Addr: ":8080", ReadHeaderTimeout: 5 * time.Second}
		slog.Error("http server stopped", "err", srv.ListenAndServe())
		os.Exit(1)
	}()

	// Any Kafka problem ends the process. The next start checks the topics, reads the saved counts back and continues
	// from the last committed offset, which also covers a broker that came back empty.
	if err := a.run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("stopped", "err", err)
		os.Exit(1)
	}
	slog.Info("stopped")
}

func envOr(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

type app struct {
	brokers               []string
	pusher                *pusher
	flushEvery, pushEvery time.Duration
	lastAlive             atomic.Int64
}

func (a *app) alive() { a.lastAlive.Store(time.Now().Unix()) }
