package processor

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	abci "github.com/cometbft/cometbft/abci/types"
	ctypes "github.com/cometbft/cometbft/rpc/core/types"
	"github.com/cometbft/cometbft/types"
	"github.com/cosmos/cosmos-sdk/codec"
	codectypes "github.com/cosmos/cosmos-sdk/codec/types"
	"github.com/cosmos/cosmos-sdk/types/tx"

	"cosmossdk.io/math"
)

const (
	OracleModuleName   = "oracle"
	MsgSubmitPriceType = "MsgSubmitPrice"
	EventTypeSetPrice  = "set_price"
	EventTypePriceData = "akash.oracle.v1.EventPriceData"
	AttributeKeyPrice  = "price"
	AttributeKeySource = "source"
	AttributeKeyDenom  = "denom"
	AttributeKeySender = "sender"
	AttributeKeyData   = "data"
	AttributeKeyID     = "id"
)

type priceDataJSON struct {
	Price     string `json:"price"`
	Timestamp string `json:"timestamp"`
}

type priceIDJSON struct {
	Denom     string `json:"denom"`
	BaseDenom string `json:"base_denom"`
}

type TxProcessor struct {
	logger            *slog.Logger
	interfaceRegistry codectypes.InterfaceRegistry
	codec             codec.Codec
}

func NewTxProcessor(logger *slog.Logger) (*TxProcessor, error) {
	interfaceRegistry := codectypes.NewInterfaceRegistry()

	cdc := codec.NewProtoCodec(interfaceRegistry)

	return &TxProcessor{
		logger:            logger,
		interfaceRegistry: interfaceRegistry,
		codec:             cdc,
	}, nil
}

func (p *TxProcessor) ProcessBlock(ctx context.Context, block *types.Block, blockResults *ctypes.ResultBlockResults) (*ProcessedBlock, error) {
	processed := &ProcessedBlock{
		Height:    block.Height,
		Time:      block.Time,
		ChainID:   block.ChainID,
		OracleTxs: make([]OracleTx, 0),
	}

	for i, txBytes := range block.Txs {
		txHash := hex.EncodeToString(txBytes.Hash())

		var txResult *abci.ExecTxResult
		if i < len(blockResults.TxsResults) {
			txResult = blockResults.TxsResults[i]
		}

		oracleTxs, err := p.extractOracleTxs(ctx, txBytes, txHash, block, txResult, i)
		if err != nil {
			p.logger.Debug("failed to process transaction",
				"tx_hash", txHash,
				"error", err,
			)
			continue
		}

		processed.OracleTxs = append(processed.OracleTxs, oracleTxs...)
	}

	if len(processed.OracleTxs) > 0 {
		p.logger.Info("found oracle transactions",
			"height", block.Height,
			"count", len(processed.OracleTxs),
		)
	}

	return processed, nil
}

func (p *TxProcessor) extractOracleTxs(
	ctx context.Context,
	txBytes []byte,
	txHash string,
	block *types.Block,
	txResult *abci.ExecTxResult,
	txIndex int,
) ([]OracleTx, error) {
	oracleTxs := make([]OracleTx, 0)

	if txResult != nil {
		oracleTxsFromEvents := p.extractFromEvents(txResult.Events, txHash, block, txIndex)
		oracleTxs = append(oracleTxs, oracleTxsFromEvents...)
	}

	if len(oracleTxs) > 0 {
		return oracleTxs, nil
	}

	oracleTxsFromTx, err := p.extractFromTxBody(txBytes, txHash, block, txIndex)
	if err != nil {
		return nil, err
	}

	return oracleTxsFromTx, nil
}

func (p *TxProcessor) extractFromEvents(events []abci.Event, txHash string, block *types.Block, txIndex int) []OracleTx {
	oracleTxs := make([]OracleTx, 0)

	for _, event := range events {
		if !p.isOracleEvent(event.Type) {
			continue
		}

		p.logger.Debug("found oracle event",
			"type", event.Type,
			"tx_hash", txHash,
		)

		oracleTx := p.parseOracleEvent(event, txHash, block, txIndex)
		if oracleTx != nil {
			oracleTxs = append(oracleTxs, *oracleTx)
		}
	}

	return oracleTxs
}

func (p *TxProcessor) isOracleEvent(eventType string) bool {
	eventLower := strings.ToLower(eventType)
	return strings.Contains(eventLower, "oracle") ||
		strings.Contains(eventLower, "price") ||
		strings.Contains(eventLower, "submit_price") ||
		eventType == EventTypeSetPrice ||
		strings.HasPrefix(eventType, "akash.oracle")
}

func (p *TxProcessor) parseOracleEvent(event abci.Event, txHash string, block *types.Block, txIndex int) *OracleTx {
	oracleTx := &OracleTx{
		TxHash:      txHash,
		BlockHeight: block.Height,
		BlockTime:   block.Time,
		Timestamp:   block.Time,
		MsgIndex:    txIndex,
		Denom:       "akt",
	}

	for _, attr := range event.Attributes {
		key := attr.Key
		value := attr.Value

		switch key {
		case "data":
			var priceData priceDataJSON
			if err := json.Unmarshal([]byte(value), &priceData); err == nil {
				price, err := math.LegacyNewDecFromStr(priceData.Price)
				if err == nil {
					oracleTx.Price = price
				}
				if ts, err := time.Parse(time.RFC3339Nano, priceData.Timestamp); err == nil {
					oracleTx.Timestamp = ts
				}
			}

		case "id":
			var priceID priceIDJSON
			if err := json.Unmarshal([]byte(value), &priceID); err == nil {
				if priceID.Denom != "" {
					oracleTx.Denom = priceID.Denom
				}
			}

		case "source":
			source := strings.Trim(value, "\"")
			oracleTx.Source = source

		case "price", "price_value", "value":
			price, err := math.LegacyNewDecFromStr(value)
			if err == nil && oracleTx.Price.IsNil() {
				oracleTx.Price = price
			}

		case "sender", "feeder", "provider":
			if oracleTx.Source == "" {
				oracleTx.Source = value
			}

		case "denom", "symbol", "asset":
			if oracleTx.Denom == "akt" {
				oracleTx.Denom = value
			}
		}
	}

	if oracleTx.Price.IsNil() || oracleTx.Price.IsZero() {
		p.logger.Debug("no price found in oracle event", "event_type", event.Type)
		return nil
	}

	return oracleTx
}

func (p *TxProcessor) extractFromTxBody(txBytes []byte, txHash string, block *types.Block, txIndex int) ([]OracleTx, error) {
	oracleTxs := make([]OracleTx, 0)

	var txRaw tx.TxRaw
	if err := p.codec.Unmarshal(txBytes, &txRaw); err != nil {
		return nil, fmt.Errorf("failed to unmarshal tx raw: %w", err)
	}

	var txBody tx.TxBody
	if err := p.codec.Unmarshal(txRaw.BodyBytes, &txBody); err != nil {
		return nil, fmt.Errorf("failed to unmarshal tx body: %w", err)
	}

	for msgIdx, msgAny := range txBody.Messages {
		if !p.isOracleMessage(msgAny.TypeUrl) {
			continue
		}

		oracleTx, err := p.parseOracleMessage(msgAny, txHash, block, msgIdx)
		if err != nil {
			p.logger.Debug("failed to parse oracle message",
				"type_url", msgAny.TypeUrl,
				"error", err,
			)
			continue
		}

		if oracleTx != nil {
			oracleTxs = append(oracleTxs, *oracleTx)
		}
	}

	return oracleTxs, nil
}

func (p *TxProcessor) isOracleMessage(typeURL string) bool {
	return strings.Contains(typeURL, "oracle") ||
		strings.Contains(typeURL, "MsgSubmitPrice") ||
		strings.Contains(typeURL, "MsgSetPrice") ||
		strings.Contains(typeURL, "MsgPriceFeed")
}

func (p *TxProcessor) parseOracleMessage(msgAny *codectypes.Any, txHash string, block *types.Block, msgIdx int) (*OracleTx, error) {
	oracleTx := &OracleTx{
		TxHash:      txHash,
		BlockHeight: block.Height,
		BlockTime:   block.Time,
		Timestamp:   block.Time,
		MsgIndex:    msgIdx,
		Denom:       "akt",
		Source:      "unknown",
		Price:       math.LegacyZeroDec(),
	}

	p.logger.Debug("parsed oracle message from tx body",
		"type_url", msgAny.TypeUrl,
		"tx_hash", txHash,
	)

	return oracleTx, nil
}
