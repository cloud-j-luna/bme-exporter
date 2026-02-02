package metrics

import (
	"context"
	"log/slog"
	"sync"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/cloud-j-luna/bme-exporter/internal/chain"
	"github.com/cloud-j-luna/bme-exporter/internal/processor"
)

var _ Metric = (*CurrentPriceMetric)(nil)

type CurrentPriceMetric struct {
	priceGauge       *prometheus.GaugeVec
	blockHeightGauge *prometheus.GaugeVec
	txCountCounter   *prometheus.CounterVec
	lastUpdateGauge  *prometheus.GaugeVec
	logger           *slog.Logger
	chainID          string
	mu               sync.RWMutex
	latestPrices     map[string]float64
}

func NewCurrentPriceMetric(logger *slog.Logger, chainID string) *CurrentPriceMetric {
	priceGauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "akash",
			Subsystem: "oracle",
			Name:      "price_value",
			Help:      "Current price value from oracle price feed transactions",
		},
		[]string{"chain_id", "denom", "source"},
	)

	blockHeightGauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "akash",
			Subsystem: "oracle",
			Name:      "price_block_height",
			Help:      "Block height of the latest price feed transaction",
		},
		[]string{"chain_id", "denom", "source"},
	)

	txCountCounter := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "akash",
			Subsystem: "oracle",
			Name:      "price_feed_transactions_total",
			Help:      "Total number of price feed transactions processed",
		},
		[]string{"chain_id", "denom", "source"},
	)

	lastUpdateGauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "akash",
			Subsystem: "oracle",
			Name:      "price_last_update_timestamp",
			Help:      "Unix timestamp of the last price update",
		},
		[]string{"chain_id", "denom", "source"},
	)

	return &CurrentPriceMetric{
		priceGauge:       priceGauge,
		blockHeightGauge: blockHeightGauge,
		txCountCounter:   txCountCounter,
		lastUpdateGauge:  lastUpdateGauge,
		logger:           logger,
		chainID:          chainID,
		latestPrices:     make(map[string]float64),
	}
}

func (m *CurrentPriceMetric) Name() string {
	return "current_price"
}

func (m *CurrentPriceMetric) Description() string {
	return "Tracks the current price value from oracle price feed transactions"
}

func (m *CurrentPriceMetric) Process(ctx context.Context, tx processor.OracleTx, block chain.BlockInfo) error {
	if tx.Price.IsNil() || tx.Price.IsZero() {
		return nil
	}

	priceFloat, err := tx.Price.Float64()
	if err != nil {
		m.logger.Warn("failed to convert price to float64",
			"price", tx.Price.String(),
			"error", err,
		)
		return nil
	}

	labels := prometheus.Labels{
		"chain_id": m.chainID,
		"denom":    tx.Denom,
		"source":   tx.Source,
	}

	m.priceGauge.With(labels).Set(priceFloat)
	m.blockHeightGauge.With(labels).Set(float64(tx.BlockHeight))
	m.txCountCounter.With(labels).Inc()
	m.lastUpdateGauge.With(labels).Set(float64(tx.BlockTime.Unix()))

	m.mu.Lock()
	key := tx.Denom + "_" + tx.Source
	m.latestPrices[key] = priceFloat
	m.mu.Unlock()

	m.logger.Info("processed price feed transaction",
		"denom", tx.Denom,
		"source", tx.Source,
		"price", priceFloat,
		"block_height", tx.BlockHeight,
		"tx_hash", tx.TxHash,
	)

	return nil
}

func (m *CurrentPriceMetric) Register(reg prometheus.Registerer) error {
	if err := reg.Register(m.priceGauge); err != nil {
		return err
	}
	if err := reg.Register(m.blockHeightGauge); err != nil {
		return err
	}
	if err := reg.Register(m.txCountCounter); err != nil {
		return err
	}
	if err := reg.Register(m.lastUpdateGauge); err != nil {
		return err
	}
	return nil
}

func (m *CurrentPriceMetric) GetLatestPrice(denom, source string) (float64, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	key := denom + "_" + source
	price, ok := m.latestPrices[key]
	return price, ok
}
