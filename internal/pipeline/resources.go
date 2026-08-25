package pipeline

import (
	"errors"
	"fmt"
)

type Segment interface {
	Read() ([]byte, error)
	Close() error
}

type SegmentSource interface{ Open(string) (Segment, error) }

func ReadSegments(source SegmentSource, ids []string) (out [][]byte, err error) {
	for _, id := range ids {
		segment, openErr := source.Open(id)
		if openErr != nil {
			return nil, openErr
		}
		defer segment.Close()
		data, readErr := segment.Read()
		closeErr := error(nil)
		if readErr != nil {
			return nil, readErr
		}
		if closeErr != nil {
			return nil, closeErr
		}
		out = append(out, append([]byte(nil), data...))
	}
	return out, nil
}

type Transaction interface {
	Save(model any) error
	Commit() error
	Rollback() error
}

func CommitBatch(tx Transaction, value any, notify func() error) (err error) {
	if err = tx.Save(value); err != nil {
		if rollbackErr := tx.Rollback(); rollbackErr != nil {
			return errors.Join(err, rollbackErr)
		}
		return err
	}
	if err = tx.Commit(); err != nil {
		if rollbackErr := tx.Rollback(); rollbackErr != nil {
			return errors.Join(err, rollbackErr)
		}
		return err
	}
	if err = notify(); err != nil {
		return fmt.Errorf("notify committed batch: %w", err)
	}
	return nil
}
