package metrics

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"net/url"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"cosmossdk.io/math"
	sdk "github.com/cosmos/cosmos-sdk/types"
)

// SupplyMetric exposes total token supply from the bank module
type SupplyMetric struct {
	totalSupplyGauge *prometheus.GaugeVec

	httpClient   *http.Client
	restEndpoint string
	chainID      string
	logger       *slog.Logger

	denoms []string
}

// NewSupplyMetric creates a new supply metric tracker
func NewSupplyMetric(logger *slog.Logger, chainID, restEndpoint string, denoms []string) *SupplyMetric {
	totalSupplyGauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "akash",
			Name:      "supply_total",
			Help:      "Total token supply by denomination",
		},
		[]string{"chain_id", "denom"},
	)

	if len(denoms) == 0 {
		denoms = []string{"uakt", "uact"}
	}

	return &SupplyMetric{
		totalSupplyGauge: totalSupplyGauge,
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
		},
		restEndpoint: restEndpoint,
		chainID:      chainID,
		logger:       logger,
		denoms:       denoms,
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
	supplies, err := m.queryTotalSupply(ctx)
	if err != nil {
		m.logger.Warn("failed to query total supply", "error", err)
		return err
	}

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
	data, err := m.queryREST(ctx)
	if err != nil {
		return nil, err
	}

	var resp struct {
		Supply []struct {
			Denom  string `json:"denom"`
			Amount string `json:"amount"`
		} `json:"supply"`
	}

	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("failed to unmarshal response: %w", err)
	}

	var coins sdk.Coins
	for _, c := range resp.Supply {
		amount, ok := new(big.Int).SetString(c.Amount, 10)
		if !ok {
			continue
		}
		coins = append(coins, sdk.NewCoin(c.Denom, math.NewIntFromBigInt(amount)))
	}

	return coins, nil
}

func (m *SupplyMetric) queryREST(ctx context.Context) ([]byte, error) {
	var allCoins []struct {
		Denom  string `json:"denom"`
		Amount string `json:"amount"`
	}

	nextKey := ""
	for {
		queryURL := fmt.Sprintf("%s/cosmos/bank/v1beta1/supply", m.restEndpoint)
		if nextKey != "" {
			queryURL += "?pagination.key=" + url.QueryEscape(nextKey)
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, queryURL, nil)
		if err != nil {
			return nil, fmt.Errorf("failed to create request: %w", err)
		}

		resp, err := m.httpClient.Do(req)
		if err != nil {
			return nil, fmt.Errorf("failed to query total supply: %w", err)
		}

		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return nil, fmt.Errorf("failed to read response: %w", err)
		}

		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("query returned status %d: %s", resp.StatusCode, string(body))
		}

		var result struct {
			Supply []struct {
				Denom  string `json:"denom"`
				Amount string `json:"amount"`
			} `json:"supply"`
			Pagination struct {
				NextKey string `json:"next_key"`
			} `json:"pagination"`
		}

		if err := json.Unmarshal(body, &result); err != nil {
			return nil, fmt.Errorf("failed to unmarshal response: %w", err)
		}

		allCoins = append(allCoins, result.Supply...)

		nextKey = result.Pagination.NextKey
		if nextKey == "" {
			break
		}
	}

	response := struct {
		Supply []struct {
			Denom  string `json:"denom"`
			Amount string `json:"amount"`
		} `json:"supply"`
	}{
		Supply: allCoins,
	}

	return json.Marshal(response)
}
