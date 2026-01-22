package metrics

import (
	"context"

	"github.com/cloud-j-luna/bme-exporter/internal/chain"
	"github.com/cloud-j-luna/bme-exporter/internal/processor"
)

type Metric interface {
	Name() string
	Description() string
	Process(ctx context.Context, tx processor.OracleTx, block chain.BlockInfo) error
}

type MetricRegistry struct {
	metrics []Metric
}

func NewRegistry() *MetricRegistry {
	return &MetricRegistry{
		metrics: make([]Metric, 0),
	}
}

func (r *MetricRegistry) Register(m Metric) {
	r.metrics = append(r.metrics, m)
}

func (r *MetricRegistry) ProcessAll(ctx context.Context, tx processor.OracleTx, block chain.BlockInfo) error {
	for _, m := range r.metrics {
		if err := m.Process(ctx, tx, block); err != nil {
			return err
		}
	}
	return nil
}

func (r *MetricRegistry) Metrics() []Metric {
	return r.metrics
}

func (r *MetricRegistry) Handler() processor.OracleTxHandler {
	return func(ctx context.Context, tx processor.OracleTx, block chain.BlockInfo) error {
		return r.ProcessAll(ctx, tx, block)
	}
}
