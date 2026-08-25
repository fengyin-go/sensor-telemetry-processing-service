package delivery

import (
	"context"
	"sync"

	"telemetry/internal/model"
)

type Job struct {
	Batch model.Batch
	Key   string
}

type Queue struct {
	mu     sync.Mutex
	jobs   []Job
	closed bool
}

func (q *Queue) Push(job Job) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return false
	}
	job.Batch = job.Batch.Clone()
	q.jobs = append(q.jobs, job)
	return true
}

func (q *Queue) Drain() []Job {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]Job, len(q.jobs))
	copy(out, q.jobs)
	q.jobs = nil
	return out
}

func (q *Queue) Close() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
}

func FanOut(ctx context.Context, jobs []Job, workers int, handle func(context.Context, Job) error) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	input := make(chan Job)
	errs := make(chan error, 1)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case job, ok := <-input:
					if !ok {
						return
					}
					if err := handle(ctx, job); err != nil {
						select {
						case errs <- err:
							cancel()
						default:
						}
						return
					}
				}
			}
		}()
	}
	go func() {
		defer close(input)
		for _, job := range jobs {
			select {
			case <-ctx.Done():
				return
			case input <- job:
			}
		}
	}()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case err := <-errs:
		<-done
		return err
	case <-done:
		return nil
	case <-ctx.Done():
		<-done
		return ctx.Err()
	}
}
