package pipeline

import (
	"sync"

	"telemetry/internal/model"
)

func (s *Service) AggregateSnapshot(stream string, release <-chan struct{}) map[string]int {
	frames := s.Store.SnapshotFrames(stream)
	if release != nil {
		<-release
	}
	out := make(map[string]int)
	for _, frame := range frames {
		out[frame.SensorID]++
	}
	return out
}

func (s *Service) RouteSnapshot(sensor string, release <-chan struct{}) []string {
	routes := s.Store.SnapshotRoutes(sensor)
	if release != nil {
		<-release
	}
	out := make([]string, 0, len(routes))
	for _, route := range routes {
		out = append(out, route.SinkID)
	}
	return out
}

func (s *Service) ConcurrentAppend(stream string, frames []model.Frame, start <-chan struct{}) {
	var wg sync.WaitGroup
	for _, frame := range frames {
		frame := frame
		wg.Add(1)
		go func() {
			defer wg.Done()
			if start != nil {
				<-start
			}
			s.Store.AppendFrame(stream, frame)
		}()
	}
	wg.Wait()
}

func (s *Service) CachePayload(key string, payload []byte, release <-chan struct{}) []byte {
	s.Store.SavePayload(key, payload)
	if release != nil {
		<-release
	}
	return s.Store.Payload(key)
}

func (s *Service) CacheLabels(key string, labels map[string]string, release <-chan struct{}) map[string]string {
	s.Store.SaveLabels(key, labels)
	if release != nil {
		<-release
	}
	return s.Store.Labels(key)
}
