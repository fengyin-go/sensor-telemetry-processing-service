package pipeline

import (
	"context"
	"testing"

	"telemetry/internal/delivery"
	"telemetry/internal/model"
	"telemetry/internal/store"
)

func TestBug027StopAllCancelsEveryActiveSessionContract(t *testing.T) {
	sink := &delivery.MemorySink{}
	service := New(store.NewMemory(), sink)
	first := service.BeginSession(context.Background(), "first-27")
	second := service.BeginSession(context.Background(), "second-27")
	_ = service.StopAll(context.Background())
	_ = service.DeliverWithRetry(first, model.Batch{ID: "first"}, 1)
	_ = service.DeliverWithRetry(second, model.Batch{ID: "second"}, 1)
	batches, _ := sink.Calls()
	if len(batches) != 0 {
		t.Fatalf("shutdown left sessions delivering: batches=%d", len(batches))
	}
}
