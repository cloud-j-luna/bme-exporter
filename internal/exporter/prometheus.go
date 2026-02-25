package exporter

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/cloud-j-luna/bme-exporter/internal/config"
)

// HealthChecker provides an interface for checking connection health.
type HealthChecker interface {
	IsHealthy() bool
}

type PrometheusExporter struct {
	cfg      *config.Config
	registry *prometheus.Registry
	server   *http.Server
	logger   *slog.Logger

	blocksProcessed *prometheus.CounterVec
	lastBlockHeight *prometheus.GaugeVec
	lastBlockTime   *prometheus.GaugeVec
	uptime          *prometheus.GaugeVec
	startTime       time.Time

	// Health checking
	healthChecker   HealthChecker
	healthCheckerMu sync.RWMutex
}

func NewPrometheusExporter(cfg *config.Config, logger *slog.Logger) *PrometheusExporter {
	registry := prometheus.NewRegistry()

	blocksProcessed := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "bme_exporter",
		Name:      "blocks_processed_total",
		Help:      "Total number of blocks processed by the exporter",
	}, []string{"chain_id"})

	lastBlockHeight := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "bme_exporter",
		Name:      "last_block_height",
		Help:      "Height of the last processed block",
	}, []string{"chain_id"})

	lastBlockTime := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "bme_exporter",
		Name:      "last_block_timestamp",
		Help:      "Unix timestamp of the last processed block",
	}, []string{"chain_id"})

	uptime := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "bme_exporter",
		Name:      "uptime_seconds",
		Help:      "Uptime of the exporter in seconds",
	}, []string{"chain_id"})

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

// SetHealthChecker sets the health checker to use for readiness and liveness probes.
func (e *PrometheusExporter) SetHealthChecker(hc HealthChecker) {
	e.healthCheckerMu.Lock()
	defer e.healthCheckerMu.Unlock()
	e.healthChecker = hc
}

// isHealthy checks if the health checker reports healthy status.
// Returns true if no health checker is set (backwards compatibility).
func (e *PrometheusExporter) isHealthy() bool {
	e.healthCheckerMu.RLock()
	defer e.healthCheckerMu.RUnlock()
	if e.healthChecker == nil {
		return true
	}
	return e.healthChecker.IsHealthy()
}

func (e *PrometheusExporter) Start(ctx context.Context) error {
	mux := http.NewServeMux()

	mux.Handle("/metrics", promhttp.HandlerFor(
		e.registry,
		promhttp.HandlerOpts{
			EnableOpenMetrics: true,
		},
	))

	// Liveness probe - checks if the service is running
	// Returns 200 if the service is alive (even if connection is unhealthy)
	// This allows Kubernetes to know the process is running
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "OK")
	})

	// Readiness probe - checks if the service is ready to accept traffic
	// Returns 503 if the connection to the node is unhealthy
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		if e.isHealthy() {
			w.WriteHeader(http.StatusOK)
			fmt.Fprintln(w, "Ready")
		} else {
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprintln(w, "Not Ready: connection to node is unhealthy")
		}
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

	labels := prometheus.Labels{"chain_id": e.cfg.ChainID}

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			e.uptime.With(labels).Set(time.Since(e.startTime).Seconds())
		}
	}
}

func (e *PrometheusExporter) RecordBlock(height int64, blockTime time.Time) {
	labels := prometheus.Labels{"chain_id": e.cfg.ChainID}
	e.blocksProcessed.With(labels).Inc()
	e.lastBlockHeight.With(labels).Set(float64(height))
	e.lastBlockTime.With(labels).Set(float64(blockTime.Unix()))
}

func (e *PrometheusExporter) Stop() error {
	if e.server != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return e.server.Shutdown(ctx)
	}
	return nil
}
