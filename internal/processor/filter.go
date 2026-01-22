package processor

import (
	"context"
	"log/slog"

	ctypes "github.com/cometbft/cometbft/rpc/core/types"
	"github.com/cometbft/cometbft/types"

	"github.com/cloud-j-luna/bme-exporter/internal/chain"
)

type OracleTxHandler func(ctx context.Context, tx OracleTx, block chain.BlockInfo) error

type OracleFilter struct {
	processor *TxProcessor
	handlers  []OracleTxHandler
	logger    *slog.Logger
}

func NewOracleFilter(logger *slog.Logger) (*OracleFilter, error) {
	processor, err := NewTxProcessor(logger)
	if err != nil {
		return nil, err
	}

	return &OracleFilter{
		processor: processor,
		handlers:  make([]OracleTxHandler, 0),
		logger:    logger,
	}, nil
}

func (f *OracleFilter) RegisterHandler(handler OracleTxHandler) {
	f.handlers = append(f.handlers, handler)
}

func (f *OracleFilter) HandleBlock(ctx context.Context, block *types.Block, blockResults *ctypes.ResultBlockResults) error {
	processed, err := f.processor.ProcessBlock(ctx, block, blockResults)
	if err != nil {
		return err
	}

	blockInfo := chain.BlockInfoFromCometBFT(block)

	for _, oracleTx := range processed.OracleTxs {
		for _, handler := range f.handlers {
			if err := handler(ctx, oracleTx, blockInfo); err != nil {
				f.logger.Error("oracle tx handler failed",
					"tx_hash", oracleTx.TxHash,
					"error", err,
				)
			}
		}
	}

	return nil
}
