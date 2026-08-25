package pipeline

import (
	"context"
	"sync"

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
}

func New(st *store.Memory, sink delivery.Sink) *Service {
	return &Service{Store: st, Sink: sink, Queue: &delivery.Queue{}, Pool: codec.NewEnvelopePool(), Leases: store.NewLeasePool(16), active: make(map[string]context.CancelFunc)}
}

func cloneBatch(batch model.Batch) model.Batch { return batch.Clone() }

// deliveryKey derives the idempotency key for a single delivery of a batch.
// The key MUST be stable across every attempt of the same delivery so the
// downstream sink can dedupe retries as one write; it therefore depends only
// on the batch identity, never on the attempt number.
func deliveryKey(batch model.Batch) string {
	return batch.ID + ":" + batch.StreamID
}
