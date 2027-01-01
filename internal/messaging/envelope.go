// Package messaging defines the message envelope, subjects and payload
// contracts shared by every service, plus the JetStream plumbing.
package messaging

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Envelope is the wire format of every command and event. The ID is the
// idempotency key: it is the JetStream Nats-Msg-Id (broker-side dedup) and
// the key consumers record in their inbox table (consumer-side dedup).
type Envelope struct {
	ID            uuid.UUID  `json:"id"`
	Type          string     `json:"type"`
	OrderID       uuid.UUID  `json:"order_id"`
	OccurredAt    time.Time  `json:"occurred_at"`
	CorrelationID uuid.UUID  `json:"correlation_id"`
	CausationID   *uuid.UUID `json:"causation_id,omitempty"`
	// Deadline is set on commands that are worth doing only until then: the
	// sender gives up at that moment and compensates on its own, so a
	// consumer drops the command instead of doing work that is about to be
	// undone. Nil means the message never expires.
	Deadline *time.Time      `json:"deadline,omitempty"`
	Data     json.RawMessage `json:"data"`
}

// ErrInvalidEnvelope is returned by Decode for structurally invalid messages.
var ErrInvalidEnvelope = errors.New("invalid envelope")

// New builds an envelope for orderID whose data is the JSON encoding of data.
// The correlation id defaults to the order id so a whole saga shares one.
func New(typ string, orderID uuid.UUID, data any) (Envelope, error) {
	raw, err := json.Marshal(data)
	if err != nil {
		return Envelope{}, fmt.Errorf("encode %s data: %w", typ, err)
	}
	return Envelope{
		ID:            uuid.New(),
		Type:          typ,
		OrderID:       orderID,
		OccurredAt:    time.Now().UTC(),
		CorrelationID: orderID,
		Data:          raw,
	}, nil
}

// CausedBy records parent as the message that caused e.
func (e Envelope) CausedBy(parent Envelope) Envelope {
	id := parent.ID
	e.CausationID = &id
	e.CorrelationID = parent.CorrelationID
	return e
}

// Expired reports whether the message's deadline has passed at now.
func (e Envelope) Expired(now time.Time) bool {
	return e.Deadline != nil && !now.Before(*e.Deadline)
}

// Reply builds a new envelope of type typ caused by e, for the same order.
func (e Envelope) Reply(typ string, data any) (Envelope, error) {
	out, err := New(typ, e.OrderID, data)
	if err != nil {
		return Envelope{}, err
	}
	return out.CausedBy(e), nil
}

// Marshal encodes the envelope as JSON.
func (e Envelope) Marshal() ([]byte, error) { return json.Marshal(e) }

// Decode parses and validates an envelope.
func Decode(b []byte) (Envelope, error) {
	var e Envelope
	if err := json.Unmarshal(b, &e); err != nil {
		return Envelope{}, fmt.Errorf("%w: %w", ErrInvalidEnvelope, err)
	}
	switch {
	case e.ID == uuid.Nil:
		return Envelope{}, fmt.Errorf("%w: missing id", ErrInvalidEnvelope)
	case e.Type == "":
		return Envelope{}, fmt.Errorf("%w: missing type", ErrInvalidEnvelope)
	case e.OrderID == uuid.Nil:
		return Envelope{}, fmt.Errorf("%w: missing order_id", ErrInvalidEnvelope)
	}
	return e, nil
}

// DecodeData unmarshals the envelope payload into v.
func (e Envelope) DecodeData(v any) error {
	if len(e.Data) == 0 {
		return fmt.Errorf("%w: %s has no data", ErrInvalidEnvelope, e.Type)
	}
	if err := json.Unmarshal(e.Data, v); err != nil {
		return fmt.Errorf("%w: decode %s data: %w", ErrInvalidEnvelope, e.Type, err)
	}
	return nil
}
