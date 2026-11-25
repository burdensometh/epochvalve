package delivery

import (
	"testing"

	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
	amqp "github.com/rabbitmq/amqp091-go"
)

func TestEnvelopeRejectsWrongIdentityAndPartition(t *testing.T) {
	config := DefaultConfig("epochvalve", 4)
	key := identity.Key{Device: identity.Device{Tenant: "synthetic", Source: "device"}, Epoch: 2, Sequence: 1}
	ref := ledger.Reference{Commit: 2, EventID: key.EventID()}
	pub, err := newMessage(ref)
	if err != nil {
		t.Fatal(err)
	}
	msg := amqp.Delivery{
		ContentType: pub.ContentType, Type: pub.Type, Body: pub.Body, MessageId: pub.MessageId, RoutingKey: routing(1),
	}
	if got, err := decodeMessage(msg, config, 1); err != nil || got != ref {
		t.Fatalf("valid message rejected: %+v %v", got, err)
	}
	if _, err := decodeMessage(msg, config, 0); err == nil {
		t.Fatal("wrong partition accepted")
	}
	msg.MessageId = "different"
	if _, err := decodeMessage(msg, config, 1); err == nil {
		t.Fatal("wrong message identity accepted")
	}
}
