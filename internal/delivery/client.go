package delivery

import (
	"context"
	"errors"
	"sync"

	"telemetry/internal/model"
)

type Sink interface {
	Send(context.Context, model.Batch, string) error
}

type MemorySink struct {
	mu       sync.Mutex
	Batches  []model.Batch
	Keys     []string
	Failures []error
	Before   func(context.Context, model.Batch)
}

func (s *MemorySink) Send(ctx context.Context, batch model.Batch, key string) error {
	if s.Before != nil {
		s.Before(ctx, batch)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.Failures) > 0 {
		err := s.Failures[0]
		s.Failures = s.Failures[1:]
		return err
	}
	s.Batches = append(s.Batches, batch.Clone())
	s.Keys = append(s.Keys, key)
	return nil
}

func (s *MemorySink) Calls() (batches []model.Batch, keys []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	batches = make([]model.Batch, len(s.Batches))
	for i := range s.Batches {
		batches[i] = s.Batches[i].Clone()
	}
	return batches, append([]string(nil), s.Keys...)
}

func NormalizeError(err error) error {
	if err == nil {
		return nil
	}
	var temporary *model.TemporaryError
	if errors.As(err, &temporary) {
		return temporary
	}
	// A rejected write (model.ErrRejected) is a permanent failure: return it as
	// is. It must not be collapsed to nil, or callers treat a rejected save as a
	// completed write and fire success notifications.
	return err
}
