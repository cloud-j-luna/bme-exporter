package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	ctypes "github.com/cometbft/cometbft/rpc/core/types"
	"github.com/cometbft/cometbft/types"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"

	"github.com/cloud-j-luna/bme-exporter/internal/chain"
	"github.com/cloud-j-luna/bme-exporter/internal/config"
	"github.com/cloud-j-luna/bme-exporter/internal/exporter"
	"github.com/cloud-j-luna/bme-exporter/internal/metrics"
	"github.com/cloud-j-luna/bme-exporter/internal/processor"
)

var (
	cfgFile string
	cfg     *config.Config
)

func main() {
	rootCmd := &cobra.Command{
		Use:   "bme-exporter",
		Short: "BME Price Feed Exporter for Akash Network",
		Long: `A Prometheus exporter that monitors Akash Network blocks
and exports metrics related to oracle price feed transactions
for the Burn-Mint Equilibrium (BME) mechanism.`,
		RunE: run,
	}

	rootCmd.PersistentFlags().StringVar(&cfgFile, "config", "", "config file (default is $HOME/.bme-exporter/config.yaml)")
	rootCmd.PersistentFlags().String("chain-id", "testnet-8", "Chain ID of the Akash network")
	rootCmd.PersistentFlags().String("rpc-endpoint", "https://testnetrpc.akashnet.net:443", "RPC endpoint URL")
	rootCmd.PersistentFlags().String("rest-endpoint", "https://testnetapi.akashnet.net", "REST endpoint URL for BME queries")
	rootCmd.PersistentFlags().String("websocket-endpoint", "wss://testnetrpc.akashnet.net/websocket", "WebSocket endpoint URL")
	rootCmd.PersistentFlags().String("prometheus-address", ":9090", "Address to expose Prometheus metrics")
	rootCmd.PersistentFlags().Int64("start-height", 0, "Starting block height (0 for latest)")
	rootCmd.PersistentFlags().String("log-level", "info", "Log level (debug, info, warn, error)")
	rootCmd.PersistentFlags().Bool("insecure-skip-verify", false, "Skip TLS certificate verification (for testing only)")
	rootCmd.PersistentFlags().Int("max-consecutive-failures", 5, "Maximum consecutive connection failures before shutting down")

	viper.BindPFlag("chain_id", rootCmd.PersistentFlags().Lookup("chain-id"))
	viper.BindPFlag("rpc_endpoint", rootCmd.PersistentFlags().Lookup("rpc-endpoint"))
	viper.BindPFlag("rest_endpoint", rootCmd.PersistentFlags().Lookup("rest-endpoint"))
	viper.BindPFlag("websocket_endpoint", rootCmd.PersistentFlags().Lookup("websocket-endpoint"))
	viper.BindPFlag("prometheus_address", rootCmd.PersistentFlags().Lookup("prometheus-address"))
	viper.BindPFlag("start_height", rootCmd.PersistentFlags().Lookup("start-height"))
	viper.BindPFlag("log_level", rootCmd.PersistentFlags().Lookup("log-level"))
	viper.BindPFlag("insecure_skip_verify", rootCmd.PersistentFlags().Lookup("insecure-skip-verify"))
	viper.BindPFlag("max_consecutive_failures", rootCmd.PersistentFlags().Lookup("max-consecutive-failures"))

	if err := rootCmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(cmd *cobra.Command, args []string) error {
	var err error
	cfg, err = config.Load()
	if err != nil {
		return fmt.Errorf("failed to load config: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("invalid config: %w", err)
	}

	logger := setupLogger(cfg.LogLevel)

	logger.Info("starting BME exporter",
		"chain_id", cfg.ChainID,
		"rpc_endpoint", cfg.RPCEndpoint,
		"rest_endpoint", cfg.RESTEndpoint,
		"prometheus_address", cfg.PrometheusAddress,
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	promExporter := exporter.NewPrometheusExporter(cfg, logger)

	currentPriceMetric := metrics.NewCurrentPriceMetric(logger, cfg.ChainID)
	if err := currentPriceMetric.Register(promExporter.Registry()); err != nil {
		return fmt.Errorf("failed to register current price metric: %w", err)
	}

	bmeSupplyMetric := metrics.NewBMESupplyMetric(logger, cfg.ChainID, cfg.RPCEndpoint, cfg.InsecureSkipVerify)
	if err := bmeSupplyMetric.Register(promExporter.Registry()); err != nil {
		return fmt.Errorf("failed to register BME supply metric: %w", err)
	}

	supplyMetric := metrics.NewSupplyMetric(logger, cfg.ChainID, cfg.RESTEndpoint, []string{"uakt", "uact"})
	if err := supplyMetric.Register(promExporter.Registry()); err != nil {
		return fmt.Errorf("failed to register supply metric: %w", err)
	}

	blockMetrics := metrics.NewBlockMetrics(logger, cfg.ChainID, cfg.RPCEndpoint)
	if err := blockMetrics.Register(promExporter.Registry()); err != nil {
		return fmt.Errorf("failed to register block metrics: %w", err)
	}

	metricRegistry := metrics.NewRegistry()
	metricRegistry.Register(currentPriceMetric)

	oracleFilter, err := processor.NewOracleFilter(logger)
	if err != nil {
		return fmt.Errorf("failed to create oracle filter: %w", err)
	}
	oracleFilter.RegisterHandler(metricRegistry.Handler())

	chainClient, err := chain.NewClient(cfg, logger)
	if err != nil {
		return fmt.Errorf("failed to create chain client: %w", err)
	}

	// Connect the chain client's health status to the prometheus exporter's health probes
	promExporter.SetHealthChecker(chainClient)

	chainClient.RegisterBlockHandler(func(ctx context.Context, block *types.Block, blockResults *ctypes.ResultBlockResults) error {
		promExporter.RecordBlock(block.Height, block.Time)

		// Record block metrics (size, tx count, tx types)
		blockMetrics.RecordBlock(block, blockResults)

		// Collect mempool metrics
		if err := blockMetrics.CollectMempool(ctx); err != nil {
			logger.Warn("failed to collect mempool metrics", "error", err)
		}

		if err := bmeSupplyMetric.Collect(ctx); err != nil {
			logger.Warn("failed to collect BME supply metrics", "error", err)
		}

		if err := supplyMetric.Collect(ctx); err != nil {
			logger.Warn("failed to collect supply metrics", "error", err)
		}

		return oracleFilter.HandleBlock(ctx, block, blockResults)
	})

	errCh := make(chan error, 2)

	go func() {
		if err := promExporter.Start(ctx); err != nil {
			errCh <- fmt.Errorf("prometheus exporter error: %w", err)
		}
	}()

	go func() {
		if err := chainClient.Start(ctx); err != nil {
			errCh <- fmt.Errorf("chain client error: %w", err)
		}
	}()

	select {
	case sig := <-sigCh:
		logger.Info("received shutdown signal", "signal", sig)
	case err := <-errCh:
		logger.Error("component error", "error", err)
	}

	logger.Info("shutting down...")
	cancel()

	if err := chainClient.Stop(); err != nil {
		logger.Warn("failed to stop chain client", "error", err)
	}

	if err := promExporter.Stop(); err != nil {
		logger.Warn("failed to stop prometheus exporter", "error", err)
	}

	logger.Info("shutdown complete")
	return nil
}

func setupLogger(level string) *slog.Logger {
	var logLevel slog.Level
	switch level {
	case "debug":
		logLevel = slog.LevelDebug
	case "info":
		logLevel = slog.LevelInfo
	case "warn":
		logLevel = slog.LevelWarn
	case "error":
		logLevel = slog.LevelError
	default:
		logLevel = slog.LevelInfo
	}

	handler := slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: logLevel,
	})

	return slog.New(handler)
}
