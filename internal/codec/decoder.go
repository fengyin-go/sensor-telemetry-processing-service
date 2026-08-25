package codec

import (
	"errors"
	"fmt"
	"strings"

	"telemetry/internal/model"
)

type Validator interface{ Validate(*model.Schema) error }

type FieldValidator struct{ Required []string }

func (v *FieldValidator) Validate(schema *model.Schema) error {
	for _, field := range v.Required {
		if _, ok := schema.Fields[field]; !ok {
			return fmt.Errorf("missing field %s", field)
		}
	}
	return nil
}

func OptionalValidator(enabled bool, required []string) Validator {
	if !enabled {
		var disabled *FieldValidator
		return disabled
	}
	return &FieldValidator{Required: append([]string(nil), required...)}
}

type Decoder struct {
	validator Validator
}

func NewDecoder(v Validator) *Decoder { return &Decoder{validator: v} }

func (d *Decoder) BuildSchema(id, spec string) (schema *model.Schema, err error) {
	schema = &model.Schema{ID: id, Fields: make(map[string]string)}
	defer func() {
		if rec := recover(); rec != nil {
			schema.Ready = false
			err = fmt.Errorf("decode schema: %v", rec)
		}
	}()
	for _, item := range strings.Split(spec, ",") {
		parts := strings.SplitN(item, ":", 2)
		if len(parts) != 2 {
			panic("invalid schema item")
		}
		schema.Fields[strings.TrimSpace(parts[0])] = strings.TrimSpace(parts[1])
	}
	if d.validator != nil {
		if err := d.validator.Validate(schema); err != nil {
			return nil, err
		}
	}
	schema.Ready = true
	return schema, nil
}

func DecodePayload(payload []byte) ([]string, error) {
	if len(payload) == 0 {
		return nil, errors.New("empty payload")
	}
	parts := strings.Split(string(payload), "|")
	out := make([]string, len(parts))
	copy(out, parts)
	return out, nil
}
