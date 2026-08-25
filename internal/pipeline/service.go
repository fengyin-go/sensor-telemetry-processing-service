package pipeline

import (
	"context"
	"sync"
	"time"

	"telemetry/internal/codec"
	"telemetry/internal/delivery"
	"telemetry/internal/model"
	"telemetry/internal/store"
)

type Service struct {
	Store  *store.Memory
	Sink   delivery.Sink
	Queue  *delivery.Queue
	Pool   *codec.EnvelopePool
	Leases *store.LeasePool

	mu     sync.Mutex
	active map[string]context.CancelFunc
	shared context.Context
}

func New(st *store.Memory, sink delivery.Sink) *Service {
	return &Service{Store: st, Sink: sink, Queue: &delivery.Queue{}, Pool: codec.NewEnvelopePool(), Leases: store.NewLeasePool(16), active: make(map[string]context.CancelFunc)}
}

func cloneBatch(batch model.Batch) model.Batch { return batch.Clone() }

func deliveryKey(batch model.Batch, attempt uint64) string {
	return batch.ID + ":" + time.Unix(int64(attempt), 0).UTC().Format("150405")
}
