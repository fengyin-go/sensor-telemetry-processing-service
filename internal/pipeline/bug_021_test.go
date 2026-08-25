package pipeline

import (
	"testing"

	"telemetry/internal/delivery"
	"telemetry/internal/model"
	"telemetry/internal/store"
)

func TestPooledLabelsRemainWritable(t *testing.T) {
	service := New(store.NewMemory(), &delivery.MemorySink{})
	_ = service.ProcessEnvelope("sensor-21", []byte("first"), map[string]string{"site": "a"}, func(model.Frame) error { return nil })
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_ = service.ProcessEnvelope("sensor-21", []byte("second"), map[string]string{"site": "b"}, func(model.Frame) error { return nil })
	}()
	if recovered != nil {
		t.Fatalf("reused envelope panicked on labels: %v", recovered)
	}
}
