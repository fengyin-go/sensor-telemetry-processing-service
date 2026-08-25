package pipeline

import (
	"testing"

	"telemetry/internal/delivery"
	"telemetry/internal/model"
	"telemetry/internal/store"
)

func TestConsumerPanicReturnsEnvelopeToPool(t *testing.T) {
	service := New(store.NewMemory(), &delivery.MemorySink{})
	known := service.Pool.Get()
	service.Pool.Put(known)
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_ = service.ProcessEnvelope("sensor-30", []byte("payload"), nil, func(model.Frame) error { panic("consumer failed") })
	}()
	returned := service.Pool.Get()
	if recovered == nil || returned != known {
		t.Fatalf("consumer panic was swallowed or envelope leaked: panic=%v returned_same=%v", recovered, returned == known)
	}
}
