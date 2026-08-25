package codec

import (
	"sync"

	"telemetry/internal/model"
)

type Envelope struct {
	SensorID string
	Payload  []byte
	Labels   map[string]string
}

func (e *Envelope) Reset() {
	e.SensorID = ""
	e.Payload = e.Payload[:0]
	if e.Labels == nil {
		e.Labels = make(map[string]string)
	} else {
		clear(e.Labels)
	}
}

func (e *Envelope) Snapshot() model.Frame {
	return model.Frame{SensorID: e.SensorID, Payload: append([]byte(nil), e.Payload...), Labels: model.CloneLabels(e.Labels)}
}

type EnvelopePool struct{ pool sync.Pool }

func NewEnvelopePool() *EnvelopePool {
	p := &EnvelopePool{}
	p.pool.New = func() any { return &Envelope{Labels: make(map[string]string)} }
	return p
}

func (p *EnvelopePool) Get() *Envelope { return p.pool.Get().(*Envelope) }

func (p *EnvelopePool) Put(e *Envelope) {
	e.Reset()
	p.pool.Put(e)
}
