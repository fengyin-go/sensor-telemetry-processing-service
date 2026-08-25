package store

import (
	"testing"

	"telemetry/internal/model"
)

func TestFrameSnapshotsCannotMutateStoredState(t *testing.T) {
	memory := NewMemory()
	memory.AppendFrame("stream-26", model.Frame{SensorID: "s26", Payload: []byte("first"), Labels: map[string]string{"site": "north"}})
	snapshot := memory.SnapshotFrames("stream-26")
	copy(snapshot[0].Payload, []byte("other"))
	snapshot[0].Labels["site"] = "south"
	stored := memory.SnapshotFrames("stream-26")
	if string(stored[0].Payload) != "first" || stored[0].Labels["site"] != "north" {
		t.Fatalf("frame snapshot mutated stored state: frame=%+v", stored[0])
	}
}
