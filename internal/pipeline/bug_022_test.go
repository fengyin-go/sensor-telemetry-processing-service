package pipeline

import (
	"errors"
	"strings"
	"testing"

	"telemetry/internal/delivery"
	"telemetry/internal/model"
)

type temporarySaveTx struct{ temporary error }

func (t temporarySaveTx) Save(any) error { return t.temporary }
func (temporarySaveTx) Commit() error    { return nil }
func (temporarySaveTx) Rollback() error  { return errors.New("rollback failed") }

func TestJoinedTransactionKeepsRetryIdentity(t *testing.T) {
	temporary := &model.TemporaryError{Err: errors.New("store unavailable")}
	err := delivery.NormalizeError(CommitBatch(temporarySaveTx{temporary: temporary}, "checkpoint", func() error { return nil }))
	if !model.IsTemporary(err) || !strings.Contains(err.Error(), "rollback failed") || !strings.Contains(err.Error(), "store unavailable") {
		t.Fatalf("combined transaction error lost identity: %v", err)
	}
}
