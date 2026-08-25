package pipeline

import (
	"context"
	"testing"
	"time"

	"telemetry/internal/delivery"
	"telemetry/internal/store"
)

func TestEmptyFanOutCompletes(t *testing.T) {
	service := New(store.NewMemory(), &delivery.MemorySink{})
	result := make(chan error, 1)
	go func() { result <- service.FanOut(context.Background(), nil, 2) }()
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("empty fanout returned error: %v", err)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatalf("empty fanout did not complete")
	}
}
