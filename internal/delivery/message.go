package delivery

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"time"

	"epochvalve/internal/ledger"
	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	referenceMessageType   = "epochvalve.acceptance-reference"
	fingerprintMessageType = "epochvalve.acceptance-fingerprint"
	contentType            = "application/json"
	MaxMessageBytes        = 768
	envelopeVersionV1      = 1
	envelopeVersionV2      = 2
)

var (
	eventPattern   = regexp.MustCompile("^ev1_[a-zA-Z0-9_-]{9,240}$")
	fingerprintPtn = regexp.MustCompile("^[a-f0-9]{64}$")
)

type Envelope struct {
	Version int `json:"version"`
	ledger.Reference
	// Fingerprint carries the authoritative payload digest on version 2
	// envelopes. It stays empty for legacy version 1 reference messages.
	Fingerprint string `json:"fingerprint,omitempty"`
}

// DecodedEnvelope keeps the transport framing alongside the validated
// acceptance identity so the consumer can decide what was actually proved.
type DecodedEnvelope struct {
	Version     int
	Reference   ledger.Reference
	Fingerprint string
}

// NewReferenceMessage builds a legacy envelope containing only the
// acceptance reference, matching the original publisher wire format.
func NewReferenceMessage(ref ledger.Reference) (amqp.Publishing, error) {
	if err := validateReference(ref); err != nil {
		return amqp.Publishing{}, err
	}
	body, err := json.Marshal(Envelope{Version: envelopeVersionV1, Reference: ref})
	if err != nil {
		return amqp.Publishing{}, fmt.Errorf("encode event envelope: %w", err)
	}
	return amqp.Publishing{
		ContentType:  contentType,
		Type:         referenceMessageType,
		MessageId:    ref.EventID,
		DeliveryMode: amqp.Persistent,
		Timestamp:    time.Now().UTC(),
		Body:         body,
	}, nil
}

// NewFingerprintMessage builds the current envelope, which binds the
// acceptance reference to a fingerprint of the received content.
func NewFingerprintMessage(ref ledger.Reference, fingerprint string) (amqp.Publishing, error) {
	if err := validateReference(ref); err != nil {
		return amqp.Publishing{}, err
	}
	if !fingerprintPtn.MatchString(fingerprint) {
		return amqp.Publishing{}, errors.New("malformed content fingerprint")
	}
	body, err := json.Marshal(Envelope{
		Version: envelopeVersionV2, Reference: ref, Fingerprint: fingerprint,
	})
	if err != nil {
		return amqp.Publishing{}, fmt.Errorf("encode fingerprint envelope: %w", err)
	}
	return amqp.Publishing{
		ContentType:  contentType,
		Type:         fingerprintMessageType,
		MessageId:    ref.EventID,
		DeliveryMode: amqp.Persistent,
		Timestamp:    time.Now().UTC(),
		Body:         body,
	}, nil
}

func decodeMessage(msg amqp.Delivery, config Config, partition int) (DecodedEnvelope, error) {
	if msg.ContentType != contentType {
		return DecodedEnvelope{}, errors.New("unsupported message type")
	}
	if len(msg.Body) == 0 || len(msg.Body) > MaxMessageBytes {
		return DecodedEnvelope{}, errors.New("message size outside envelope limit")
	}
	reader := json.NewDecoder(bytes.NewReader(msg.Body))
	reader.DisallowUnknownFields()
	var envelope Envelope
	if err := reader.Decode(&envelope); err != nil {
		return DecodedEnvelope{}, errors.New("malformed acceptance envelope")
	}
	if err := reader.Decode(new(any)); err != io.EOF {
		return DecodedEnvelope{}, errors.New("trailing acceptance envelope content")
	}
	switch envelope.Version {
	case envelopeVersionV1:
		if msg.Type != referenceMessageType || envelope.Fingerprint != "" {
			return DecodedEnvelope{}, errors.New("legacy reference envelope has inconsistent framing")
		}
	case envelopeVersionV2:
		if msg.Type != fingerprintMessageType {
			return DecodedEnvelope{}, errors.New("fingerprint envelope has inconsistent framing")
		}
		if !fingerprintPtn.MatchString(envelope.Fingerprint) {
			return DecodedEnvelope{}, errors.New("fingerprint envelope is missing a valid content fingerprint")
		}
	default:
		return DecodedEnvelope{}, errors.New("unsupported envelope version")
	}
	if err := validateReference(envelope.Reference); err != nil {
		return DecodedEnvelope{}, err
	}
	if msg.MessageId != envelope.EventID {
		return DecodedEnvelope{}, errors.New("message id does not match envelope")
	}
	if config.Partition(envelope.Commit) != partition || msg.RoutingKey != routing(partition) {
		return DecodedEnvelope{}, errors.New("envelope arrived in the wrong partition")
	}
	return DecodedEnvelope{
		Version:     envelope.Version,
		Reference:   envelope.Reference,
		Fingerprint: envelope.Fingerprint,
	}, nil
}

func validateReference(ref ledger.Reference) error {
	if ref.Commit < 1 || !eventPattern.MatchString(ref.EventID) {
		return errors.New("malformed acceptance reference")
	}
	return nil
}

// fingerprintMismatchReason reports a quarantine reason only when a
// fingerprint-bearing envelope claims content different from the authority.
// Legacy reference envelopes never produce a mismatch here.
func fingerprintMismatchReason(envelope DecodedEnvelope, event ledger.Event) (string, bool) {
	if envelope.Version != envelopeVersionV2 || envelope.Fingerprint == event.Digest {
		return "", false
	}
	return fmt.Sprintf(
		"content fingerprint mismatch: message %s does not match authority %s",
		envelope.Fingerprint, event.Digest), true
}
