package pipeline

import (
	"context"
	"errors"
	"time"

	"telemetry/internal/delivery"
	"telemetry/internal/model"
)

func (s *Service) DeliverWithRetry(ctx context.Context, batch model.Batch, attempts int) error {
	// One idempotency key for the entire delivery — shared by every attempt so
	// the downstream sink coalesces retries into a single write.
	key := deliveryKey(batch)
	var last error
	for i := 0; i < attempts; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := delivery.NormalizeError(s.Sink.Send(ctx, cloneBatch(batch), key))
		if err == nil {
			return nil
		}
		last = err
		if !model.IsTemporary(err) {
			return err
		}
		var temp *model.TemporaryError
		if errors.As(err, &temp) && temp.After > 0 {
			timer := time.NewTimer(temp.After)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	return last
}

func (s *Service) BeginSession(parent context.Context, id string) context.Context {
	ctx, cancel := context.WithCancel(parent)
	s.mu.Lock()
	if old := s.active[id]; old != nil {
		old()
	}
	s.active[id] = cancel
	s.mu.Unlock()
	return ctx
}

func (s *Service) EndSession(id string) {
	s.mu.Lock()
	cancel := s.active[id]
	delete(s.active, id)
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (s *Service) StopAll(ctx context.Context) error {
	s.mu.Lock()
	cancels := make([]context.CancelFunc, 0, len(s.active))
	for _, cancel := range s.active {
		cancels = append(cancels, cancel)
	}
	s.active = make(map[string]context.CancelFunc)
	s.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}

func (s *Service) FanOut(ctx context.Context, jobs []delivery.Job, workers int) error {
	return delivery.FanOut(ctx, jobs, workers, func(ctx context.Context, job delivery.Job) error {
		return s.Sink.Send(ctx, job.Batch, job.Key)
	})
}
