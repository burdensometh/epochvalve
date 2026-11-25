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
	messageType     = "epochvalve.acceptance-reference"
	contentType     = "application/json"
	MaxMessageBytes = 512
)

var eventPattern = regexp.MustCompile("^ev1_[a-zA-Z0-9_-]{9,240}$")

type Envelope struct {
	Version int `json:"version"`
	ledger.Reference
}

func newMessage(ref ledger.Reference) (amqp.Publishing, error) {
	if err := validateReference(ref); err != nil {
		return amqp.Publishing{}, err
	}
	body, err := json.Marshal(Envelope{Version: 1, Reference: ref})
	if err != nil {
		return amqp.Publishing{}, fmt.Errorf("encode event envelope: %w", err)
	}
	return amqp.Publishing{
		ContentType:  contentType,
		Type:         messageType,
		MessageId:    ref.EventID,
		DeliveryMode: amqp.Persistent,
		Timestamp:    time.Now().UTC(),
		Body:         body,
	}, nil
}

func decodeMessage(msg amqp.Delivery, config Config, partition int) (ledger.Reference, error) {
	if msg.ContentType != contentType || msg.Type != messageType {
		return ledger.Reference{}, errors.New("unsupported message type")
	}
	if len(msg.Body) == 0 || len(msg.Body) > MaxMessageBytes {
		return ledger.Reference{}, errors.New("message size outside envelope limit")
	}
	reader := json.NewDecoder(bytes.NewReader(msg.Body))
	reader.DisallowUnknownFields()
	var envelope Envelope
	if err := reader.Decode(&envelope); err != nil {
		return ledger.Reference{}, errors.New("malformed acceptance envelope")
	}
	if err := reader.Decode(new(any)); err != io.EOF {
		return ledger.Reference{}, errors.New("trailing acceptance envelope content")
	}
	if envelope.Version != 1 {
		return ledger.Reference{}, errors.New("unsupported envelope version")
	}
	if err := validateReference(envelope.Reference); err != nil {
		return ledger.Reference{}, err
	}
	if msg.MessageId != envelope.EventID {
		return ledger.Reference{}, errors.New("message id does not match envelope")
	}
	if config.Partition(envelope.Commit) != partition || msg.RoutingKey != routing(partition) {
		return ledger.Reference{}, errors.New("envelope arrived in the wrong partition")
	}
	return envelope.Reference, nil
}

func validateReference(ref ledger.Reference) error {
	if ref.Commit < 1 || !eventPattern.MatchString(ref.EventID) {
		return errors.New("malformed acceptance reference")
	}
	return nil
}
