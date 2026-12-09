package delivery

import (
	"encoding/json"
	"strings"
	"testing"

	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
	amqp "github.com/rabbitmq/amqp091-go"
)

func sampleReference(t *testing.T) ledger.Reference {
	t.Helper()
	key := identity.Key{Device: identity.Device{Tenant: "synthetic", Source: "device"}, Epoch: 2, Sequence: 1}
	return ledger.Reference{Commit: 2, EventID: key.EventID()}
}

func asDelivery(pub amqp.Publishing, partition int) amqp.Delivery {
	return amqp.Delivery{
		ContentType: pub.ContentType, Type: pub.Type, Body: pub.Body,
		MessageId: pub.MessageId, RoutingKey: routing(partition),
	}
}

func TestReferenceEnvelopeRoundTrip(t *testing.T) {
	config := DefaultConfig("epochvalve", 4)
	ref := sampleReference(t)
	pub, err := NewReferenceMessage(ref)
	if err != nil {
		t.Fatal(err)
	}
	if pub.Type != referenceMessageType {
		t.Fatalf("legacy envelope type = %q", pub.Type)
	}
	got, err := decodeMessage(asDelivery(pub, 1), config, 1)
	if err != nil {
		t.Fatalf("legacy reference rejected: %v", err)
	}
	if got.Version != envelopeVersionV1 || got.Reference != ref || got.Fingerprint != "" {
		t.Fatalf("unexpected decoded envelope: %+v", got)
	}
	if _, err := decodeMessage(asDelivery(pub, 1), config, 0); err == nil {
		t.Fatal("wrong partition accepted")
	}
	wrong := asDelivery(pub, 1)
	wrong.MessageId = "different"
	if _, err := decodeMessage(wrong, config, 1); err == nil {
		t.Fatal("wrong message identity accepted")
	}
}

func TestFingerprintEnvelopeRoundTrip(t *testing.T) {
	config := DefaultConfig("epochvalve", 4)
	ref := sampleReference(t)
	fingerprint := strings.Repeat("a", 64)
	pub, err := NewFingerprintMessage(ref, fingerprint)
	if err != nil {
		t.Fatal(err)
	}
	if pub.Type != fingerprintMessageType {
		t.Fatalf("fingerprint envelope type = %q", pub.Type)
	}
	got, err := decodeMessage(asDelivery(pub, 1), config, 1)
	if err != nil {
		t.Fatalf("fingerprint envelope rejected: %v", err)
	}
	if got.Version != envelopeVersionV2 || got.Reference != ref || got.Fingerprint != fingerprint {
		t.Fatalf("unexpected decoded envelope: %+v", got)
	}

	var envelope Envelope
	if err := json.Unmarshal(pub.Body, &envelope); err != nil {
		t.Fatal(err)
	}
	if envelope.Version != envelopeVersionV2 || envelope.Fingerprint != fingerprint {
		t.Fatalf("wire envelope lost fingerprint: %+v", envelope)
	}
}

func TestEnvelopeFramingIsVersionConsistent(t *testing.T) {
	config := DefaultConfig("epochvalve", 4)
	ref := sampleReference(t)
	fingerprint := strings.Repeat("b", 64)

	legacy, err := NewReferenceMessage(ref)
	if err != nil {
		t.Fatal(err)
	}
	swapped := asDelivery(legacy, 1)
	swapped.Type = fingerprintMessageType
	if _, err := decodeMessage(swapped, config, 1); err == nil {
		t.Fatal("v1 body accepted under the fingerprint message type")
	}

	current, err := NewFingerprintMessage(ref, fingerprint)
	if err != nil {
		t.Fatal(err)
	}
	downgraded := asDelivery(current, 1)
	downgraded.Type = referenceMessageType
	if _, err := decodeMessage(downgraded, config, 1); err == nil {
		t.Fatal("v2 body accepted under the reference message type")
	}

	if _, err := NewFingerprintMessage(ref, "too-short"); err == nil {
		t.Fatal("malformed fingerprint accepted at publication")
	}
	if _, err := NewReferenceMessage(ledger.Reference{Commit: 0, EventID: ref.EventID}); err == nil {
		t.Fatal("malformed reference accepted at publication")
	}
}

func TestUnknownEnvelopeVersionRejected(t *testing.T) {
	config := DefaultConfig("epochvalve", 4)
	ref := sampleReference(t)
	pub, err := NewReferenceMessage(ref)
	if err != nil {
		t.Fatal(err)
	}
	var envelope Envelope
	if err := json.Unmarshal(pub.Body, &envelope); err != nil {
		t.Fatal(err)
	}
	envelope.Version = 99
	raw, err := json.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}
	msg := asDelivery(pub, 1)
	msg.Body = raw
	if _, err := decodeMessage(msg, config, 1); err == nil {
		t.Fatal("unknown envelope version accepted")
	}
}

func TestFingerprintMismatchIsQuarantineDecision(t *testing.T) {
	ref := sampleReference(t)
	authority := ledger.Event{
		Reference: ref,
		Digest:    strings.Repeat("a", 64),
	}
	legacy := DecodedEnvelope{Version: envelopeVersionV1, Reference: ref}
	if reason, mismatch := fingerprintMismatchReason(legacy, authority); mismatch {
		t.Fatalf("legacy reference envelope treated as mismatch: %s", reason)
	}
	matching := DecodedEnvelope{
		Version: envelopeVersionV2, Reference: ref, Fingerprint: authority.Digest,
	}
	if reason, mismatch := fingerprintMismatchReason(matching, authority); mismatch {
		t.Fatalf("matching fingerprint treated as mismatch: %s", reason)
	}
	foreign := DecodedEnvelope{
		Version: envelopeVersionV2, Reference: ref, Fingerprint: strings.Repeat("f", 64),
	}
	reason, mismatch := fingerprintMismatchReason(foreign, authority)
	if !mismatch || !strings.Contains(reason, "content fingerprint mismatch") {
		t.Fatalf("foreign fingerprint not quarantined: mismatch=%v reason=%q", mismatch, reason)
	}
}
