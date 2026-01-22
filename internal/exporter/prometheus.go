package exporter

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/cloud-j-luna/bme-exporter/internal/config"
)

type PrometheusExporter struct {
	cfg      *config.Config
	registry *prometheus.Registry
	server   *http.Server
	logger   *slog.Logger

	blocksProcessed prometheus.Counter
	lastBlockHeight prometheus.Gauge
	lastBlockTime   prometheus.Gauge
	uptime          prometheus.Gauge
	startTime       time.Time
}

func NewPrometheusExporter(cfg *config.Config, logger *slog.Logger) *PrometheusExporter {
	registry := prometheus.NewRegistry()

	blocksProcessed := prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: "bme_exporter",
		Name:      "blocks_processed_total",
		Help:      "Total number of blocks processed by the exporter",
	})

	lastBlockHeight := prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "bme_exporter",
		Name:      "last_block_height",
		Help:      "Height of the last processed block",
	})

	lastBlockTime := prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "bme_exporter",
		Name:      "last_block_timestamp",
		Help:      "Unix timestamp of the last processed block",
	})

	uptime := prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "bme_exporter",
		Name:      "uptime_seconds",
		Help:      "Uptime of the exporter in seconds",
	})

	registry.MustRegister(blocksProcessed)
	registry.MustRegister(lastBlockHeight)
	registry.MustRegister(lastBlockTime)
	registry.MustRegister(uptime)
	registry.MustRegister(prometheus.NewGoCollector())
	registry.MustRegister(prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}))

	return &PrometheusExporter{
		cfg:             cfg,
		registry:        registry,
		logger:          logger,
		blocksProcessed: blocksProcessed,
		lastBlockHeight: lastBlockHeight,
		lastBlockTime:   lastBlockTime,
		uptime:          uptime,
		startTime:       time.Now(),
	}
}

func (e *PrometheusExporter) Registry() *prometheus.Registry {
	return e.registry
}

func (e *PrometheusExporter) Start(ctx context.Context) error {
	mux := http.NewServeMux()

	mux.Handle("/metrics", promhttp.HandlerFor(
		e.registry,
		promhttp.HandlerOpts{
			EnableOpenMetrics: true,
		},
	))

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "OK")
	})

	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "Ready")
	})

	e.server = &http.Server{
		Addr:         e.cfg.PrometheusAddress,
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	go e.updateUptime(ctx)

	e.logger.Info("starting prometheus exporter", "address", e.cfg.PrometheusAddress)

	go func() {
		<-ctx.Done()
		e.logger.Info("shutting down prometheus exporter")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := e.server.Shutdown(shutdownCtx); err != nil {
			e.logger.Error("failed to shutdown prometheus server", "error", err)
		}
	}()

	if err := e.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return fmt.Errorf("failed to start prometheus server: %w", err)
	}

	return nil
}

func (e *PrometheusExporter) updateUptime(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			e.uptime.Set(time.Since(e.startTime).Seconds())
		}
	}
}

func (e *PrometheusExporter) RecordBlock(height int64, blockTime time.Time) {
	e.blocksProcessed.Inc()
	e.lastBlockHeight.Set(float64(height))
	e.lastBlockTime.Set(float64(blockTime.Unix()))
}

func (e *PrometheusExporter) Stop() error {
	if e.server != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return e.server.Shutdown(ctx)
	}
	return nil
}
