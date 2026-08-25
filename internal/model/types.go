package model

import (
	"errors"
	"fmt"
	"time"
)

type Frame struct {
	SensorID string
	Sequence uint64
	Payload  []byte
	Labels   map[string]string
	At       time.Time
}

func (f Frame) Clone() Frame {
	out := f
	if f.Payload != nil {
		out.Payload = append([]byte(nil), f.Payload...)
	}
	out.Labels = CloneLabels(f.Labels)
	return out
}

type Batch struct {
	ID       string
	StreamID string
	Frames   []Frame
	Version  uint64
}

func (b Batch) Clone() Batch {
	b.Frames = append([]Frame(nil), b.Frames...)
	for i := range b.Frames {
		b.Frames[i] = b.Frames[i].Clone()
	}
	return b
}

type Route struct {
	SensorID string
	SinkID   string
	Tags     []string
}

func (r Route) Clone() Route {
	r.Tags = append([]string(nil), r.Tags...)
	return r
}

type Checkpoint struct {
	StreamID string
	Offset   uint64
	Version  uint64
}

type DeliveryState struct {
	BatchID  string
	Status   string
	Attempt  uint64
	Revision uint64
}

type Schema struct {
	ID     string
	Fields map[string]string
	Ready  bool
}

func (s *Schema) Clone() *Schema {
	if s == nil {
		return nil
	}
	out := *s
	out.Fields = make(map[string]string, len(s.Fields))
	for k, v := range s.Fields {
		out.Fields[k] = v
	}
	return &out
}

func CloneLabels(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

var ErrRejected = errors.New("telemetry rejected")

type TemporaryError struct {
	After time.Duration
	Err   error
}

func (e *TemporaryError) Error() string   { return fmt.Sprintf("temporary sink failure: %v", e.Err) }
func (e *TemporaryError) Unwrap() error   { return e.Err }
func (e *TemporaryError) Temporary() bool { return true }

func IsTemporary(err error) bool {
	var target interface{ Temporary() bool }
	return errors.As(err, &target) && target.Temporary()
}
