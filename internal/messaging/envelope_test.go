package messaging

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestEnvelopeRoundTripAndCausation(t *testing.T) {
	order := uuid.New()
	cmd, err := New(CmdChargePayment, order, ChargePayment{AmountCents: 1234, Currency: "USD"})
	if err != nil {
		t.Fatal(err)
	}
	if cmd.CorrelationID != order || cmd.CausationID != nil {
		t.Fatalf("new envelope correlation/causation wrong: %+v", cmd)
	}
	reply, err := cmd.Reply(EvtPaymentSucceeded, PaymentSucceeded{AmountCents: 1234})
	if err != nil {
		t.Fatal(err)
	}
	if reply.OrderID != order || reply.CorrelationID != order || reply.CausationID == nil || *reply.CausationID != cmd.ID || reply.ID == cmd.ID {
		t.Fatalf("reply ids wrong: %+v", reply)
	}
	b, err := reply.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	var data PaymentSucceeded
	if err := got.DecodeData(&data); err != nil || data.AmountCents != 1234 {
		t.Fatalf("data = %+v, %v", data, err)
	}
	if got.ID != reply.ID || got.Type != EvtPaymentSucceeded || !got.OccurredAt.Equal(reply.OccurredAt) {
		t.Fatalf("round trip mismatch: %+v vs %+v", got, reply)
	}
}

func TestDecodeRejectsInvalid(t *testing.T) {
	id, order := uuid.NewString(), uuid.NewString()
	for name, body := range map[string]string{
		"not json":   `{`,
		"no id":      `{"type":"x","order_id":"` + order + `"}`,
		"no type":    `{"id":"` + id + `","order_id":"` + order + `"}`,
		"no order":   `{"id":"` + id + `","type":"x"}`,
		"bad uuid":   `{"id":"nope","type":"x","order_id":"` + order + `"}`,
		"array body": `[]`,
	} {
		if _, err := Decode([]byte(body)); !errors.Is(err, ErrInvalidEnvelope) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
	env := Envelope{ID: uuid.New(), Type: "x", OrderID: uuid.New()}
	var v struct{}
	if err := env.DecodeData(&v); !errors.Is(err, ErrInvalidEnvelope) {
		t.Errorf("empty data: %v", err)
	}
	env.Data = []byte(`"str"`)
	var n struct{ A int }
	if err := env.DecodeData(&n); !errors.Is(err, ErrInvalidEnvelope) {
		t.Errorf("wrong shape: %v", err)
	}
}

func TestEnvelopeDeadline(t *testing.T) {
	env, err := New(CmdChargePayment, uuid.New(), ChargePayment{})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if env.Expired(now.Add(1000 * time.Hour)) {
		t.Error("an envelope without a deadline expired")
	}
	if b, _ := env.Marshal(); strings.Contains(string(b), "deadline") {
		t.Errorf("unset deadline on the wire: %s", b)
	}

	env.Deadline = &now
	b, _ := env.Marshal()
	got, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	if got.Expired(now.Add(-time.Microsecond)) || !got.Expired(now) || !got.Expired(now.Add(time.Second)) {
		t.Errorf("deadline %v (sent %v) not honoured", got.Deadline, now)
	}
	// The answer to a command is not bound by the command's deadline.
	if reply, _ := got.Reply(EvtPaymentSucceeded, PaymentSucceeded{}); reply.Deadline != nil {
		t.Error("reply inherited the deadline")
	}
}
