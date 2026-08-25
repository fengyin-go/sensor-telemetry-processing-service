package store

import (
	"errors"
	"sync"

	"telemetry/internal/model"
)

var ErrNotFound = errors.New("not found")

type Memory struct {
	mu          sync.RWMutex
	frames      map[string][]model.Frame
	routes      map[string][]model.Route
	checkpoints map[string]model.Checkpoint
	deliveries  map[string]model.DeliveryState
	schemas     map[string]*model.Schema
	payloads    map[string][]byte
	labels      map[string]map[string]string
}

func NewMemory() *Memory {
	return &Memory{
		frames:      make(map[string][]model.Frame),
		routes:      make(map[string][]model.Route),
		checkpoints: make(map[string]model.Checkpoint),
		deliveries:  make(map[string]model.DeliveryState),
		schemas:     make(map[string]*model.Schema),
		payloads:    make(map[string][]byte),
		labels:      make(map[string]map[string]string),
	}
}

func (m *Memory) AppendFrame(stream string, frame model.Frame) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.frames[stream] = append(m.frames[stream], frame.Clone())
}

func (m *Memory) ReplaceFrames(stream string, frames []model.Frame) {
	m.mu.Lock()
	defer m.mu.Unlock()
	copyFrames := make([]model.Frame, len(frames))
	for i := range frames {
		copyFrames[i] = frames[i].Clone()
	}
	m.frames[stream] = copyFrames
}

func (m *Memory) SnapshotFrames(stream string) []model.Frame {
	m.mu.RLock()
	defer m.mu.RUnlock()
	frames := m.frames[stream]
	out := make([]model.Frame, len(frames))
	for i := range frames {
		out[i] = frames[i].Clone()
	}
	return out
}

func (m *Memory) SetRoutes(sensor string, routes []model.Route) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]model.Route, len(routes))
	for i := range routes {
		out[i] = routes[i].Clone()
	}
	m.routes[sensor] = out
}

func (m *Memory) SnapshotRoutes(sensor string) []model.Route {
	m.mu.RLock()
	defer m.mu.RUnlock()
	routes := m.routes[sensor]
	out := make([]model.Route, len(routes))
	for i := range routes {
		out[i] = routes[i].Clone()
	}
	return out
}

func (m *Memory) SavePayload(key string, payload []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.payloads[key] = append([]byte(nil), payload...)
}

func (m *Memory) Payload(key string) []byte {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]byte(nil), m.payloads[key]...)
}

func (m *Memory) SaveLabels(key string, labels map[string]string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.labels[key] = model.CloneLabels(labels)
}

func (m *Memory) Labels(key string) map[string]string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return model.CloneLabels(m.labels[key])
}

func (m *Memory) AdvanceCheckpoint(next model.Checkpoint) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	current, ok := m.checkpoints[next.StreamID]
	if ok && next.Version <= current.Version {
		return false
	}
	m.checkpoints[next.StreamID] = next
	return true
}

func (m *Memory) Checkpoint(stream string) (model.Checkpoint, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	cp, ok := m.checkpoints[stream]
	return cp, ok
}

func (m *Memory) ApplyDelivery(next model.DeliveryState) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	current, ok := m.deliveries[next.BatchID]
	if ok && next.Revision <= current.Revision {
		return false
	}
	m.deliveries[next.BatchID] = next
	return true
}

func (m *Memory) Delivery(batchID string) (model.DeliveryState, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	state, ok := m.deliveries[batchID]
	return state, ok
}

func (m *Memory) PublishSchema(schema *model.Schema) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.schemas[schema.ID] = schema.Clone()
}

func (m *Memory) Schema(id string) (*model.Schema, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	schema, ok := m.schemas[id]
	if !ok {
		return nil, ErrNotFound
	}
	return schema.Clone(), nil
}
