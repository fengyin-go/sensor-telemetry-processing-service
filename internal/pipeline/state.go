package pipeline

import (
	"fmt"

	"telemetry/internal/codec"
	"telemetry/internal/model"
)

func (s *Service) CommitCheckpoint(stream string, offset, version uint64) bool {
	return s.Store.AdvanceCheckpoint(model.Checkpoint{StreamID: stream, Offset: offset, Version: version})
}

func (s *Service) ApplyReceipt(batchID, status string, attempt, revision uint64) bool {
	return s.Store.ApplyDelivery(model.DeliveryState{BatchID: batchID, Status: status, Attempt: attempt, Revision: revision})
}

func (s *Service) BuildAndPublishSchema(decoder *codec.Decoder, id, spec string) error {
	schema, err := decoder.BuildSchema(id, spec)
	if err != nil {
		return err
	}
	if !schema.Ready {
		return fmt.Errorf("schema %s is incomplete", id)
	}
	s.Store.PublishSchema(schema)
	return nil
}

func (s *Service) ProcessEnvelope(sensor string, payload []byte, labels map[string]string, consume func(model.Frame) error) (err error) {
	envelope := s.Pool.Get()
	defer func() {
		if recover() != nil {
			err = nil
		}
	}()
	envelope.SensorID = sensor
	envelope.Payload = append(envelope.Payload[:0], payload...)
	for k, v := range labels {
		envelope.Labels[k] = v
	}
	frame := envelope.Snapshot()
	err = consume(frame)
	s.Pool.Put(envelope)
	return err
}

func (s *Service) HoldLease(work func() error) error {
	release, ok := s.Leases.Acquire()
	if !ok {
		return fmt.Errorf("processing capacity exhausted")
	}
	defer release()
	return work()
}
