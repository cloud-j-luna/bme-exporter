package metrics

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	bmetypes "pkg.akt.dev/go/node/bme/v1"
)

type BMESupplyMetric struct {
	// Circuit breaker status metrics
	statusGauge          *prometheus.GaugeVec
	collateralRatioGauge *prometheus.GaugeVec
	warnThresholdGauge   *prometheus.GaugeVec
	haltThresholdGauge   *prometheus.GaugeVec
	mintsAllowedGauge    *prometheus.GaugeVec
	refundsAllowedGauge  *prometheus.GaugeVec

	// Vault state metrics
	vaultBalanceGauge  *prometheus.GaugeVec
	totalBurnedGauge   *prometheus.GaugeVec
	totalMintedGauge   *prometheus.GaugeVec
	remintCreditsGauge *prometheus.GaugeVec

	httpClient  *http.Client
	rpcEndpoint string
	chainID     string
	logger      *slog.Logger
}

type abciQueryResponse struct {
	Result struct {
		Response struct {
			Code   int    `json:"code"`
			Value  string `json:"value"`
			Height string `json:"height"`
		} `json:"response"`
	} `json:"result"`
}

func NewBMESupplyMetric(logger *slog.Logger, chainID, rpcEndpoint string, insecure bool) *BMESupplyMetric {
	// Circuit breaker status metrics
	statusGauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "akash",
			Subsystem: "bme",
			Name:      "status",
			Help:      "Current circuit breaker status (0=unspecified, 1=healthy, 2=warning, 3=halt_cr, 4=halt_oracle)",
		},
		[]string{"chain_id"},
	)

	collateralRatioGauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "akash",
			Subsystem: "bme",
			Name:      "collateral_ratio",
			Help:      "Current collateral ratio (CR = VaultAKT * Price / OutstandingACT)",
		},
		[]string{"chain_id"},
	)

	warnThresholdGauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "akash",
			Subsystem: "bme",
			Name:      "warn_threshold",
			Help:      "Warning threshold for collateral ratio",
		},
		[]string{"chain_id"},
	)

	haltThresholdGauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "akash",
			Subsystem: "bme",
			Name:      "halt_threshold",
			Help:      "Halt threshold for collateral ratio",
		},
		[]string{"chain_id"},
	)

	mintsAllowedGauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "akash",
			Subsystem: "bme",
			Name:      "mints_allowed",
			Help:      "Whether new ACT mints are allowed (1=yes, 0=no)",
		},
		[]string{"chain_id"},
	)

	refundsAllowedGauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "akash",
			Subsystem: "bme",
			Name:      "refunds_allowed",
			Help:      "Whether ACT refunds are allowed (1=yes, 0=no)",
		},
		[]string{"chain_id"},
	)

	// Vault state metrics
	vaultBalanceGauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "akash",
			Subsystem: "bme",
			Name:      "vault_balance",
			Help:      "Current vault balance by denomination",
		},
		[]string{"chain_id", "denom"},
	)

	totalBurnedGauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "akash",
			Subsystem: "bme",
			Name:      "total_burned",
			Help:      "Total tokens burned by denomination",
		},
		[]string{"chain_id", "denom"},
	)

	totalMintedGauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "akash",
			Subsystem: "bme",
			Name:      "total_minted",
			Help:      "Total tokens minted by denomination",
		},
		[]string{"chain_id", "denom"},
	)

	remintCreditsGauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "akash",
			Subsystem: "bme",
			Name:      "remint_credits",
			Help:      "Available remint credits by denomination",
		},
		[]string{"chain_id", "denom"},
	)

	return &BMESupplyMetric{
		statusGauge:          statusGauge,
		collateralRatioGauge: collateralRatioGauge,
		warnThresholdGauge:   warnThresholdGauge,
		haltThresholdGauge:   haltThresholdGauge,
		mintsAllowedGauge:    mintsAllowedGauge,
		refundsAllowedGauge:  refundsAllowedGauge,
		vaultBalanceGauge:    vaultBalanceGauge,
		totalBurnedGauge:     totalBurnedGauge,
		totalMintedGauge:     totalMintedGauge,
		remintCreditsGauge:   remintCreditsGauge,
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
		},
		rpcEndpoint: rpcEndpoint,
		chainID:     chainID,
		logger:      logger,
	}
}

func (m *BMESupplyMetric) Name() string {
	return "bme_supply"
}

func (m *BMESupplyMetric) Description() string {
	return "BME module supply and circuit breaker metrics"
}

func (m *BMESupplyMetric) Register(reg prometheus.Registerer) error {
	collectors := []prometheus.Collector{
		m.statusGauge,
		m.collateralRatioGauge,
		m.warnThresholdGauge,
		m.haltThresholdGauge,
		m.mintsAllowedGauge,
		m.refundsAllowedGauge,
		m.vaultBalanceGauge,
		m.totalBurnedGauge,
		m.totalMintedGauge,
		m.remintCreditsGauge,
	}

	for _, c := range collectors {
		if err := reg.Register(c); err != nil {
			return err
		}
	}
	return nil
}

func (m *BMESupplyMetric) Collect(ctx context.Context) error {
	// Collect circuit breaker status
	if err := m.collectStatus(ctx); err != nil {
		m.logger.Warn("failed to collect BME status", "error", err)
	}

	// Collect vault state
	if err := m.collectVaultState(ctx); err != nil {
		m.logger.Warn("failed to collect BME vault state", "error", err)
	}

	return nil
}

func (m *BMESupplyMetric) collectStatus(ctx context.Context) error {
	data, err := m.queryABCI(ctx, "/akash.bme.v1.Query/Status")
	if err != nil {
		return err
	}

	var status bmetypes.QueryStatusResponse
	if err := status.Unmarshal(data); err != nil {
		return fmt.Errorf("failed to unmarshal status response: %w", err)
	}

	labels := prometheus.Labels{"chain_id": m.chainID}

	m.statusGauge.With(labels).Set(float64(status.Status))

	if cr, err := status.CollateralRatio.Float64(); err == nil {
		m.collateralRatioGauge.With(labels).Set(cr)
	}

	if wt, err := status.WarnThreshold.Float64(); err == nil {
		m.warnThresholdGauge.With(labels).Set(wt)
	}

	if ht, err := status.HaltThreshold.Float64(); err == nil {
		m.haltThresholdGauge.With(labels).Set(ht)
	}

	if status.MintsAllowed {
		m.mintsAllowedGauge.With(labels).Set(1)
	} else {
		m.mintsAllowedGauge.With(labels).Set(0)
	}

	if status.RefundsAllowed {
		m.refundsAllowedGauge.With(labels).Set(1)
	} else {
		m.refundsAllowedGauge.With(labels).Set(0)
	}

	m.logger.Debug("updated BME status metrics",
		"status", status.Status,
		"collateral_ratio", status.CollateralRatio.String(),
		"mints_allowed", status.MintsAllowed,
		"refunds_allowed", status.RefundsAllowed,
	)

	return nil
}

func (m *BMESupplyMetric) collectVaultState(ctx context.Context) error {
	data, err := m.queryABCI(ctx, "/akash.bme.v1.Query/VaultState")
	if err != nil {
		return err
	}

	var resp bmetypes.QueryVaultStateResponse
	if err := resp.Unmarshal(data); err != nil {
		return fmt.Errorf("failed to unmarshal vault state response: %w", err)
	}

	state := resp.VaultState

	// Update vault balance gauges
	for _, coin := range state.Balances {
		amount := float64(coin.Amount.Int64())
		m.vaultBalanceGauge.With(prometheus.Labels{
			"chain_id": m.chainID,
			"denom":    coin.Denom,
		}).Set(amount)
	}

	// Update total burned gauges
	for _, coin := range state.TotalBurned {
		amount := float64(coin.Amount.Int64())
		m.totalBurnedGauge.With(prometheus.Labels{
			"chain_id": m.chainID,
			"denom":    coin.Denom,
		}).Set(amount)
	}

	// Update total minted gauges
	for _, coin := range state.TotalMinted {
		amount := float64(coin.Amount.Int64())
		m.totalMintedGauge.With(prometheus.Labels{
			"chain_id": m.chainID,
			"denom":    coin.Denom,
		}).Set(amount)
	}

	// Update remint credits gauges
	for _, coin := range state.RemintCredits {
		amount := float64(coin.Amount.Int64())
		m.remintCreditsGauge.With(prometheus.Labels{
			"chain_id": m.chainID,
			"denom":    coin.Denom,
		}).Set(amount)
	}

	m.logger.Debug("updated BME vault state metrics",
		"balances", len(state.Balances),
		"total_burned", len(state.TotalBurned),
		"total_minted", len(state.TotalMinted),
	)

	return nil
}

func (m *BMESupplyMetric) queryABCI(ctx context.Context, path string) ([]byte, error) {
	queryPath := url.QueryEscape(fmt.Sprintf(`"%s"`, path))
	queryURL := fmt.Sprintf("%s/abci_query?path=%s&data=\"\"", m.rpcEndpoint, queryPath)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, queryURL, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	resp, err := m.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to query %s: %w", path, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("query %s returned status %d", path, resp.StatusCode)
	}

	var abciResp abciQueryResponse
	if err := json.NewDecoder(resp.Body).Decode(&abciResp); err != nil {
		return nil, fmt.Errorf("failed to decode ABCI response: %w", err)
	}

	if abciResp.Result.Response.Code != 0 {
		return nil, fmt.Errorf("ABCI query failed with code %d", abciResp.Result.Response.Code)
	}

	if abciResp.Result.Response.Value == "" {
		return nil, fmt.Errorf("empty response from query")
	}

	return base64.StdEncoding.DecodeString(abciResp.Result.Response.Value)
}
