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

	sdk "github.com/cosmos/cosmos-sdk/types"
	banktypes "github.com/cosmos/cosmos-sdk/x/bank/types"
)

// SupplyMetric exposes total token supply from the bank module
type SupplyMetric struct {
	totalSupplyGauge *prometheus.GaugeVec

	httpClient  *http.Client
	rpcEndpoint string
	chainID     string
	logger      *slog.Logger

	// Denominations to track
	denoms []string
}

// NewSupplyMetric creates a new supply metric tracker
func NewSupplyMetric(logger *slog.Logger, chainID, rpcEndpoint string, denoms []string) *SupplyMetric {
	totalSupplyGauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "akash",
			Name:      "supply_total",
			Help:      "Total token supply by denomination",
		},
		[]string{"chain_id", "denom"},
	)

	if len(denoms) == 0 {
		// Default to tracking AKT and ACT
		denoms = []string{"uakt", "uact"}
	}

	return &SupplyMetric{
		totalSupplyGauge: totalSupplyGauge,
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
		},
		rpcEndpoint: rpcEndpoint,
		chainID:     chainID,
		logger:      logger,
		denoms:      denoms,
	}
}

func (m *SupplyMetric) Name() string {
	return "supply"
}

func (m *SupplyMetric) Description() string {
	return "Total token supply from the bank module"
}

func (m *SupplyMetric) Register(reg prometheus.Registerer) error {
	return reg.Register(m.totalSupplyGauge)
}

func (m *SupplyMetric) Collect(ctx context.Context) error {
	// Query total supply (returns all denoms)
	supplies, err := m.queryTotalSupply(ctx)
	if err != nil {
		m.logger.Warn("failed to query total supply", "error", err)
		return err
	}

	// Filter and set metrics for tracked denoms
	denomSet := make(map[string]bool)
	for _, d := range m.denoms {
		denomSet[d] = true
	}

	for _, coin := range supplies {
		if !denomSet[coin.Denom] {
			continue
		}

		m.totalSupplyGauge.With(prometheus.Labels{
			"chain_id": m.chainID,
			"denom":    coin.Denom,
		}).Set(float64(coin.Amount.Int64()))

		m.logger.Debug("updated supply metric",
			"denom", coin.Denom,
			"amount", coin.Amount.String(),
		)
	}

	return nil
}

func (m *SupplyMetric) queryTotalSupply(ctx context.Context) (sdk.Coins, error) {
	// Query TotalSupply with empty request
	data, err := m.queryABCI(ctx, "/cosmos.bank.v1beta1.Query/TotalSupply", nil)
	if err != nil {
		return nil, err
	}

	// Unmarshal the response
	var resp banktypes.QueryTotalSupplyResponse
	if err := resp.Unmarshal(data); err != nil {
		return nil, fmt.Errorf("failed to unmarshal response: %w", err)
	}

	return resp.Supply, nil
}

func (m *SupplyMetric) queryABCI(ctx context.Context, path string, data []byte) ([]byte, error) {
	queryPath := url.QueryEscape(fmt.Sprintf(`"%s"`, path))

	var queryURL string
	if len(data) == 0 {
		queryURL = fmt.Sprintf("%s/abci_query?path=%s&data=\"\"", m.rpcEndpoint, queryPath)
	} else {
		dataHex := fmt.Sprintf(`"%X"`, data)
		queryURL = fmt.Sprintf("%s/abci_query?path=%s&data=%s", m.rpcEndpoint, queryPath, url.QueryEscape(dataHex))
	}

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

	var abciResp struct {
		Result struct {
			Response struct {
				Code  int    `json:"code"`
				Value string `json:"value"`
				Log   string `json:"log"`
			} `json:"response"`
		} `json:"result"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&abciResp); err != nil {
		return nil, fmt.Errorf("failed to decode ABCI response: %w", err)
	}

	if abciResp.Result.Response.Code != 0 {
		return nil, fmt.Errorf("ABCI query failed with code %d: %s", abciResp.Result.Response.Code, abciResp.Result.Response.Log)
	}

	if abciResp.Result.Response.Value == "" {
		return nil, fmt.Errorf("empty response from query")
	}

	return base64.StdEncoding.DecodeString(abciResp.Result.Response.Value)
}
