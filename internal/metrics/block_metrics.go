package metrics

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	abci "github.com/cometbft/cometbft/abci/types"
	ctypes "github.com/cometbft/cometbft/rpc/core/types"
	"github.com/cometbft/cometbft/types"
	"github.com/prometheus/client_golang/prometheus"
)

type BlockMetrics struct {
	// Current block state (gauges)
	blockHeight    *prometheus.GaugeVec
	blockSize      *prometheus.GaugeVec
	blockTxCount   *prometheus.GaugeVec
	blockTimestamp *prometheus.GaugeVec

	// Throughput counters
	blocksProcessed *prometheus.CounterVec
	txsProcessed    *prometheus.CounterVec
	bytesProcessed  *prometheus.CounterVec

	// Transaction type counter
	txsByType *prometheus.CounterVec

	// Distribution histograms
	blockSizeHist *prometheus.HistogramVec
	txCountHist   *prometheus.HistogramVec

	// Mempool gauges
	mempoolSize    *prometheus.GaugeVec
	mempoolTxCount *prometheus.GaugeVec

	httpClient  *http.Client
	rpcEndpoint string
	chainID     string
	logger      *slog.Logger
}

type numUnconfirmedTxsResponse struct {
	Result struct {
		NTxs       string `json:"n_txs"`
		Total      string `json:"total"`
		TotalBytes string `json:"total_bytes"`
	} `json:"result"`
}

func NewBlockMetrics(logger *slog.Logger, chainID, rpcEndpoint string) *BlockMetrics {
	labels := []string{"chain_id"}

	blockHeight := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "akash",
			Subsystem: "block",
			Name:      "height",
			Help:      "Current block height",
		},
		labels,
	)

	blockSize := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "akash",
			Subsystem: "block",
			Name:      "size_bytes",
			Help:      "Size of the latest block in bytes",
		},
		labels,
	)

	blockTxCount := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "akash",
			Subsystem: "block",
			Name:      "tx_count",
			Help:      "Number of transactions in the latest block",
		},
		labels,
	)

	blockTimestamp := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "akash",
			Subsystem: "block",
			Name:      "timestamp_seconds",
			Help:      "Unix timestamp of the latest block",
		},
		labels,
	)

	blocksProcessed := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "akash",
			Name:      "blocks_processed_total",
			Help:      "Total number of blocks processed",
		},
		labels,
	)

	txsProcessed := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "akash",
			Name:      "txs_processed_total",
			Help:      "Total number of transactions processed",
		},
		labels,
	)

	bytesProcessed := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "akash",
			Name:      "bytes_processed_total",
			Help:      "Total bytes processed across all blocks",
		},
		labels,
	)

	txsByType := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "akash",
			Name:      "txs_by_type_total",
			Help:      "Total transactions by message type",
		},
		[]string{"chain_id", "msg_type"},
	)

	blockSizeHist := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "akash",
			Subsystem: "block",
			Name:      "size_bytes_histogram",
			Help:      "Histogram of block sizes in bytes",
			Buckets:   []float64{1000, 5000, 10000, 50000, 100000, 500000, 1000000, 5000000},
		},
		labels,
	)

	txCountHist := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "akash",
			Subsystem: "block",
			Name:      "tx_count_histogram",
			Help:      "Histogram of transaction counts per block",
			Buckets:   []float64{0, 1, 5, 10, 25, 50, 100, 250, 500, 1000},
		},
		labels,
	)

	mempoolSize := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "akash",
			Subsystem: "mempool",
			Name:      "size_bytes",
			Help:      "Total size of pending transactions in mempool in bytes",
		},
		labels,
	)

	mempoolTxCount := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "akash",
			Subsystem: "mempool",
			Name:      "tx_count",
			Help:      "Number of pending transactions in the mempool",
		},
		labels,
	)

	return &BlockMetrics{
		blockHeight:     blockHeight,
		blockSize:       blockSize,
		blockTxCount:    blockTxCount,
		blockTimestamp:  blockTimestamp,
		blocksProcessed: blocksProcessed,
		txsProcessed:    txsProcessed,
		bytesProcessed:  bytesProcessed,
		txsByType:       txsByType,
		blockSizeHist:   blockSizeHist,
		txCountHist:     txCountHist,
		mempoolSize:     mempoolSize,
		mempoolTxCount:  mempoolTxCount,
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
		},
		rpcEndpoint: rpcEndpoint,
		chainID:     chainID,
		logger:      logger,
	}
}

func (m *BlockMetrics) Name() string {
	return "block_metrics"
}

func (m *BlockMetrics) Description() string {
	return "Block size, transaction count, and mempool metrics"
}

func (m *BlockMetrics) Register(reg prometheus.Registerer) error {
	collectors := []prometheus.Collector{
		m.blockHeight,
		m.blockSize,
		m.blockTxCount,
		m.blockTimestamp,
		m.blocksProcessed,
		m.txsProcessed,
		m.bytesProcessed,
		m.txsByType,
		m.blockSizeHist,
		m.txCountHist,
		m.mempoolSize,
		m.mempoolTxCount,
	}

	for _, c := range collectors {
		if err := reg.Register(c); err != nil {
			return err
		}
	}
	return nil
}

func (m *BlockMetrics) RecordBlock(block *types.Block, blockResults *ctypes.ResultBlockResults) {
	labels := prometheus.Labels{"chain_id": m.chainID}

	blockSize := m.calculateBlockSize(block)
	txCount := len(block.Txs)

	// Update current state gauges
	m.blockHeight.With(labels).Set(float64(block.Height))
	m.blockSize.With(labels).Set(float64(blockSize))
	m.blockTxCount.With(labels).Set(float64(txCount))
	m.blockTimestamp.With(labels).Set(float64(block.Time.Unix()))

	// Update throughput counters
	m.blocksProcessed.With(labels).Inc()
	m.txsProcessed.With(labels).Add(float64(txCount))
	m.bytesProcessed.With(labels).Add(float64(blockSize))

	// Update distribution histograms
	m.blockSizeHist.With(labels).Observe(float64(blockSize))
	m.txCountHist.With(labels).Observe(float64(txCount))

	// Extract and count transaction types from block results
	if blockResults != nil {
		m.recordTxTypes(blockResults)
	}

	m.logger.Debug("recorded block metrics",
		"height", block.Height,
		"size_bytes", blockSize,
		"tx_count", txCount,
	)
}

func (m *BlockMetrics) recordTxTypes(blockResults *ctypes.ResultBlockResults) {
	for _, txResult := range blockResults.TxsResults {
		msgTypes := m.extractMsgTypes(txResult.Events)
		for _, msgType := range msgTypes {
			m.txsByType.With(prometheus.Labels{
				"chain_id": m.chainID,
				"msg_type": msgType,
			}).Inc()
		}
	}
}

func (m *BlockMetrics) extractMsgTypes(events []abci.Event) []string {
	var msgTypes []string
	seen := make(map[string]bool)

	for _, event := range events {
		if event.Type == "message" {
			for _, attr := range event.Attributes {
				if attr.Key == "action" {
					msgType := simplifyMsgType(attr.Value)
					if !seen[msgType] {
						seen[msgType] = true
						msgTypes = append(msgTypes, msgType)
					}
				}
			}
		}
	}

	return msgTypes
}

// simplifyMsgType converts full protobuf type URLs to readable names
// e.g., "/cosmos.bank.v1beta1.MsgSend" -> "MsgSend"
func simplifyMsgType(fullType string) string {
	// Remove leading slash if present
	fullType = strings.TrimPrefix(fullType, "/")

	// Get the last part after the final dot
	parts := strings.Split(fullType, ".")
	if len(parts) > 0 {
		return parts[len(parts)-1]
	}
	return fullType
}

func (m *BlockMetrics) calculateBlockSize(block *types.Block) int {
	var totalSize int
	for _, tx := range block.Txs {
		totalSize += len(tx)
	}

	// Add estimated header size (typically ~300-500 bytes)
	headerSize := 500

	return totalSize + headerSize
}

func (m *BlockMetrics) CollectMempool(ctx context.Context) error {
	queryURL := fmt.Sprintf("%s/num_unconfirmed_txs", m.rpcEndpoint)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, queryURL, nil)
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	resp, err := m.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to query mempool: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("mempool query returned status %d", resp.StatusCode)
	}

	var mempoolResp numUnconfirmedTxsResponse
	if err := json.NewDecoder(resp.Body).Decode(&mempoolResp); err != nil {
		return fmt.Errorf("failed to decode mempool response: %w", err)
	}

	labels := prometheus.Labels{"chain_id": m.chainID}

	var txCount, totalBytes int64
	fmt.Sscanf(mempoolResp.Result.NTxs, "%d", &txCount)
	fmt.Sscanf(mempoolResp.Result.TotalBytes, "%d", &totalBytes)

	m.mempoolTxCount.With(labels).Set(float64(txCount))
	m.mempoolSize.With(labels).Set(float64(totalBytes))

	m.logger.Debug("updated mempool metrics",
		"tx_count", txCount,
		"total_bytes", totalBytes,
	)

	return nil
}
