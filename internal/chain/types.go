package chain

import (
	"time"

	"github.com/cometbft/cometbft/types"
)

type BlockInfo struct {
	Height    int64
	Hash      string
	Time      time.Time
	ChainID   string
	NumTxs    int
	Proposer  string
}

type TxResult struct {
	Hash   string
	Height int64
	Index  uint32
	Code   uint32
	Data   []byte
	Log    string
	Events []Event
}

type Event struct {
	Type       string
	Attributes []Attribute
}

type Attribute struct {
	Key   string
	Value string
}

func BlockInfoFromCometBFT(block *types.Block) BlockInfo {
	return BlockInfo{
		Height:    block.Height,
		Hash:      block.Hash().String(),
		Time:      block.Time,
		ChainID:   block.ChainID,
		NumTxs:    len(block.Txs),
		Proposer:  block.ProposerAddress.String(),
	}
}
