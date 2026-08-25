package store

import (
	"testing"

	"telemetry/internal/model"
)

func TestEmptySchemaCloneHasWritableFields(t *testing.T) {
	memory := NewMemory()
	schema := &model.Schema{ID: "empty-29", Ready: true}
	memory.PublishSchema(schema)
	cloned, err := memory.Schema("empty-29")
	var recovered any
	func() { defer func() { recovered = recover() }(); cloned.Fields["value"] = "f64" }()
	if err != nil || recovered != nil || len(schema.Fields) != 0 {
		t.Fatalf("empty schema clone was not writable and isolated: err=%v panic=%v original=%v", err, recovered, schema.Fields)
	}
}
