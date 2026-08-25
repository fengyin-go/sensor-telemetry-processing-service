package pipeline

import (
	"errors"
	"testing"

	"telemetry/internal/delivery"
	"telemetry/internal/model"
)

type saveRejectTx struct{}

func (*saveRejectTx) Save(any) error  { return model.ErrRejected }
func (*saveRejectTx) Commit() error   { return nil }
func (*saveRejectTx) Rollback() error { return nil }

func TestRejectedSaveRemainsVisible(t *testing.T) {
	tx := &saveRejectTx{}
	notified := false
	err := delivery.NormalizeError(CommitBatch(tx, "checkpoint", func() error { notified = true; return nil }))
	if !errors.Is(err, model.ErrRejected) || notified {
		t.Fatalf("save failure was swallowed: err=%v notified=%v", err, notified)
	}
}
