package pipeline

import (
	"context"
	"testing"

	"telemetry/internal/delivery"
	"telemetry/internal/model"
	"telemetry/internal/store"
)

func TestNewSessionDoesNotReuseCancelledContext(t *testing.T) {
	sink := &delivery.MemorySink{}
	service := New(store.NewMemory(), sink)
	firstParent, firstCancel := context.WithCancel(context.Background())
	_ = service.BeginSession(firstParent, "first")
	firstCancel()
	service.EndSession("first")
	second := service.BeginSession(context.Background(), "second")
	err := service.DeliverWithRetry(second, model.Batch{ID: "fresh-19"}, 1)
	batches, _ := sink.Calls()
	if err != nil || len(batches) != 1 {
		t.Fatalf("fresh session reused cancelled context: err=%v delivered=%d", err, len(batches))
	}
}
