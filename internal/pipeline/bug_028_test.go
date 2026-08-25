package pipeline

import (
	"context"
	"errors"
	"testing"

	"telemetry/internal/delivery"
	"telemetry/internal/model"
	"telemetry/internal/store"
)

type keyRecordingSink struct{ keys []string }

func (s *keyRecordingSink) Send(_ context.Context, _ model.Batch, key string) error {
	s.keys = append(s.keys, key)
	if len(s.keys) == 1 {
		return &model.TemporaryError{Err: errors.New("temporary")}
	}
	return nil
}

func TestRetriesReuseDeliveryKey(t *testing.T) {
	sink := &keyRecordingSink{}
	service := New(store.NewMemory(), sink)
	err := service.DeliverWithRetry(context.Background(), model.Batch{ID: "batch-28"}, 2)
	if err != nil || len(sink.keys) != 2 || sink.keys[0] != sink.keys[1] {
		t.Fatalf("retry changed delivery key: err=%v keys=%v", err, sink.keys)
	}
	_ = delivery.Job{}
}
