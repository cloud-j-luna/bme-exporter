package chain

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"math"
	gohttp "net/http"
	"sync"
	"time"

	"github.com/cometbft/cometbft/rpc/client/http"
	ctypes "github.com/cometbft/cometbft/rpc/core/types"
	"github.com/cometbft/cometbft/types"

	"github.com/cloud-j-luna/bme-exporter/internal/config"
)

type BlockHandler func(ctx context.Context, block *types.Block, blockResults *ctypes.ResultBlockResults) error

// HealthChecker provides an interface for checking connection health.
type HealthChecker interface {
	IsHealthy() bool
}

// DefaultMaxConsecutiveFailures is the default number of consecutive failures before considering unhealthy.
const DefaultMaxConsecutiveFailures = 5

type Client struct {
	cfg           *config.Config
	rpcClient     *http.HTTP
	blockHandlers []BlockHandler
	mu            sync.RWMutex
	logger        *slog.Logger

	// Health tracking
	consecutiveFailures    int
	maxConsecutiveFailures int
	healthy                bool
	healthMu               sync.RWMutex
}

func NewClient(cfg *config.Config, logger *slog.Logger) (*Client, error) {
	maxFailures := cfg.MaxConsecutiveFailures
	if maxFailures <= 0 {
		maxFailures = DefaultMaxConsecutiveFailures
	}
	return &Client{
		cfg:                    cfg,
		blockHandlers:          make([]BlockHandler, 0),
		logger:                 logger,
		maxConsecutiveFailures: maxFailures,
		healthy:                false,
	}, nil
}

// IsHealthy returns true if the client has a healthy connection to the node.
func (c *Client) IsHealthy() bool {
	c.healthMu.RLock()
	defer c.healthMu.RUnlock()
	return c.healthy
}

// setHealthy updates the health status of the client.
func (c *Client) setHealthy(healthy bool) {
	c.healthMu.Lock()
	defer c.healthMu.Unlock()
	if c.healthy != healthy {
		c.logger.Info("connection health status changed", "healthy", healthy)
	}
	c.healthy = healthy
}

// recordSuccess resets the consecutive failure counter and marks the client as healthy.
func (c *Client) recordSuccess() {
	c.healthMu.Lock()
	defer c.healthMu.Unlock()
	c.consecutiveFailures = 0
	if !c.healthy {
		c.logger.Info("connection health status changed", "healthy", true)
	}
	c.healthy = true
}

// recordFailure increments the consecutive failure counter and returns true if the threshold is exceeded.
func (c *Client) recordFailure() bool {
	c.healthMu.Lock()
	defer c.healthMu.Unlock()
	c.consecutiveFailures++
	if c.consecutiveFailures >= c.maxConsecutiveFailures {
		if c.healthy {
			c.logger.Error("connection health status changed", "healthy", false, "consecutive_failures", c.consecutiveFailures)
		}
		c.healthy = false
		return true
	}
	return false
}

func (c *Client) RegisterBlockHandler(handler BlockHandler) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.blockHandlers = append(c.blockHandlers, handler)
}

func (c *Client) connect(ctx context.Context) error {
	c.logger.Info("connecting to RPC endpoint", "endpoint", c.cfg.RPCEndpoint)

	tlsConfig := &tls.Config{
		MinVersion: tls.VersionTLS12,
	}

	if c.cfg.InsecureSkipVerify {
		c.logger.Warn("TLS certificate verification is disabled")
		tlsConfig.InsecureSkipVerify = true
	}

	httpClient := &gohttp.Client{
		Timeout: 30 * time.Second,
		Transport: &gohttp.Transport{
			TLSClientConfig:       tlsConfig,
			TLSHandshakeTimeout:   10 * time.Second,
			ResponseHeaderTimeout: 30 * time.Second,
		},
	}

	client, err := http.NewWithClient(c.cfg.RPCEndpoint, "", httpClient)
	if err != nil {
		return fmt.Errorf("failed to create RPC client: %w", err)
	}

	status, err := client.Status(ctx)
	if err != nil {
		return fmt.Errorf("failed to connect to RPC endpoint: %w", err)
	}

	c.rpcClient = client
	c.logger.Info("connected to RPC endpoint",
		"chain_id", status.NodeInfo.Network,
		"latest_height", status.SyncInfo.LatestBlockHeight,
	)
	return nil
}

func (c *Client) Start(ctx context.Context) error {
	if err := c.connectWithRetry(ctx); err != nil {
		return err
	}

	return c.pollBlocks(ctx)
}

func (c *Client) connectWithRetry(ctx context.Context) error {
	delay := time.Duration(c.cfg.ReconnectInterval) * time.Second
	maxDelay := time.Duration(c.cfg.MaxReconnectDelay) * time.Second
	attempt := 0

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		if err := c.connect(ctx); err != nil {
			attempt++
			c.logger.Warn("connection failed, retrying",
				"attempt", attempt,
				"delay", delay,
				"error", err,
			)

			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
			}

			delay = time.Duration(math.Min(float64(delay*2), float64(maxDelay)))
			continue
		}

		return nil
	}
}

func (c *Client) pollBlocks(ctx context.Context) error {
	c.logger.Info("starting block polling")

	status, err := c.rpcClient.Status(ctx)
	if err != nil {
		return fmt.Errorf("failed to get initial status: %w", err)
	}

	currentHeight := status.SyncInfo.LatestBlockHeight
	if c.cfg.StartHeight > 0 {
		currentHeight = c.cfg.StartHeight - 1
		c.logger.Info("using configured start height", "start_height", c.cfg.StartHeight, "latest_height", status.SyncInfo.LatestBlockHeight)
	}
	c.logger.Info("starting from height", "height", currentHeight)

	// Mark as healthy since we successfully got the initial status
	c.recordSuccess()

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			c.logger.Info("stopping block poller")
			return nil

		case <-ticker.C:
			latestHeight, err := c.GetLatestBlockHeight(ctx)
			if err != nil {
				c.logger.Warn("failed to get latest height", "error", err)
				if c.recordFailure() {
					return fmt.Errorf("connection unhealthy: %d consecutive failures exceeded threshold: %w", c.maxConsecutiveFailures, err)
				}
				continue
			}

			// Successfully got latest height, record success
			c.recordSuccess()

			for currentHeight < latestHeight {
				currentHeight++

				block, err := c.GetBlock(ctx, currentHeight)
				if err != nil {
					c.logger.Error("failed to get block", "height", currentHeight, "error", err)
					if c.recordFailure() {
						return fmt.Errorf("connection unhealthy: %d consecutive failures exceeded threshold: %w", c.maxConsecutiveFailures, err)
					}
					currentHeight--
					break
				}

				// Successfully got block, record success
				c.recordSuccess()

				if err := c.processBlock(ctx, block); err != nil {
					c.logger.Error("failed to process block",
						"height", block.Height,
						"error", err,
					)
					// Processing errors are not connection failures, don't track them
				}
			}
		}
	}
}

func (c *Client) processBlock(ctx context.Context, block *types.Block) error {
	c.logger.Debug("processing block",
		"height", block.Height,
		"txs", len(block.Txs),
	)

	blockResults, err := c.rpcClient.BlockResults(ctx, &block.Height)
	if err != nil {
		return fmt.Errorf("failed to get block results: %w", err)
	}

	c.mu.RLock()
	handlers := make([]BlockHandler, len(c.blockHandlers))
	copy(handlers, c.blockHandlers)
	c.mu.RUnlock()

	for _, handler := range handlers {
		if err := handler(ctx, block, blockResults); err != nil {
			c.logger.Error("block handler failed",
				"height", block.Height,
				"error", err,
			)
		}
	}

	return nil
}

func (c *Client) reconnect(ctx context.Context) error {
	c.logger.Info("attempting reconnection")

	c.rpcClient = nil

	return c.connectWithRetry(ctx)
}

func (c *Client) Stop() error {
	return nil
}

func (c *Client) GetBlock(ctx context.Context, height int64) (*types.Block, error) {
	result, err := c.rpcClient.Block(ctx, &height)
	if err != nil {
		return nil, fmt.Errorf("failed to get block at height %d: %w", height, err)
	}
	return result.Block, nil
}

func (c *Client) GetLatestBlockHeight(ctx context.Context) (int64, error) {
	status, err := c.rpcClient.Status(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to get status: %w", err)
	}
	return status.SyncInfo.LatestBlockHeight, nil
}
