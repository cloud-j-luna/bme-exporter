package processor

import (
	"time"

	"cosmossdk.io/math"
)

type OracleTx struct {
	TxHash      string
	BlockHeight int64
	BlockTime   time.Time
	Source      string
	Price       math.LegacyDec
	Denom       string
	Timestamp   time.Time
	MsgIndex    int
}

type ProcessedBlock struct {
	Height    int64
	Time      time.Time
	ChainID   string
	OracleTxs []OracleTx
}
