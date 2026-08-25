package delivery

import (
	"context"
	"testing"

	"telemetry/internal/model"
)

func TestSinkHistoryOwnsDeliveredBatch(t *testing.T) {
	sink := &MemorySink{}
	batch := model.Batch{ID: "delivered-25", Frames: []model.Frame{{SensorID: "s25", Payload: []byte("first")}}}
	_ = sink.Send(context.Background(), batch, "key-25")
	copy(batch.Frames[0].Payload, []byte("other"))
	batches, _ := sink.Calls()
	if len(batches) != 1 || string(batches[0].Frames[0].Payload) != "first" {
		t.Fatalf("sink history followed caller buffer: batches=%v", batches)
	}
}
