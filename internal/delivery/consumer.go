package delivery

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
	amqp "github.com/rabbitmq/amqp091-go"
)

type Consumer struct {
	Primary *ledger.Primary
	Target  *ledger.Target
	Config  Config
	Member  string
	Logger  *slog.Logger
}

func (c Consumer) Run(ctx context.Context, conn *amqp.Connection) error {
	if err := c.Config.Validate(); err != nil {
		return err
	}
	if c.Member == "" || c.Primary == nil || c.Target == nil || c.Logger == nil {
		return errors.New("consumer is missing required dependencies")
	}
	topology, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open topology channel: %w", err)
	}
	err = c.Config.Declare(topology)
	topology.Close()
	if err != nil {
		return err
	}
	group, stop := context.WithCancel(ctx)
	defer stop()
	exits := make(chan error, c.Config.Partitions)
	var wg sync.WaitGroup
	for partition := 0; partition < c.Config.Partitions; partition++ {
		wg.Add(1)
		go func(partition int) {
			defer wg.Done()
			exits <- c.consumePartition(group, conn, partition)
		}(partition)
	}
	first := <-exits
	stop()
	wg.Wait()
	return first
}

func (c Consumer) consumePartition(ctx context.Context, conn *amqp.Connection, partition int) error {
	channel, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open consumer channel: %w", err)
	}
	defer channel.Close()
	if err := channel.Qos(c.Config.Prefetch, 0, false); err != nil {
		return fmt.Errorf("set consumer prefetch: %w", err)
	}
	name := c.Member + "-" + strconv.Itoa(partition)
	messages, err := channel.ConsumeWithContext(ctx, c.Config.queue(partition), name, false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume partition %d: %w", partition, err)
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg, ok := <-messages:
			if !ok {
				return fmt.Errorf("delivery stream for partition %d closed", partition)
			}
			if err := c.handle(ctx, partition, msg); err != nil {
				return err
			}
		}
	}
}

func (c Consumer) handle(ctx context.Context, partition int, msg amqp.Delivery) error {
	envelope, err := decodeMessage(msg, c.Config, partition)
	if err != nil {
		return c.reject(ctx, msg, nil, err.Error())
	}
	ref := envelope.Reference

	operation, stop := context.WithTimeout(ctx, c.Config.OperationTimeout)
	defer stop()
	event, err := c.Primary.Event(operation, ref.Commit)
	if errors.Is(err, ledger.ErrEventMissing) {
		return c.reject(ctx, msg, &ref.Commit, "acceptance reference is absent")
	}
	if err != nil {
		return c.retry(ctx, msg, err)
	}
	if event.Reference != ref {
		return c.reject(ctx, msg, &ref.Commit, "acceptance identity mismatches stored commit")
	}
	// A fingerprint-bearing message proves the received content, not just the
	// acceptance reference. A mismatch is a permanent quarantine decision: the
	// message is acknowledged so later legitimate deliveries keep flowing.
	if reason, mismatch := fingerprintMismatchReason(envelope, event); mismatch {
		return c.reject(ctx, msg, &ref.Commit, reason)
	}
	_, err = c.Target.Project(operation, event, envelope.Fingerprint)
	if errors.Is(err, ledger.ErrProjectionConflict) || errors.Is(err, identity.ErrInvalid) {
		return c.reject(ctx, msg, &ref.Commit, err.Error())
	}
	if err != nil {
		return c.retry(ctx, msg, err)
	}
	if err := msg.Ack(false); err != nil {
		return fmt.Errorf("confirm committed target event %d to broker: %w", ref.Commit, err)
	}
	return nil
}

func boundedText(value string, maxBytes int) string {
	value = strings.ToValidUTF8(value, "?")
	value = strings.ReplaceAll(value, string(rune(0)), "?")
	if len(value) <= maxBytes {
		return value
	}
	for end := maxBytes; end > 0; end-- {
		if utf8.RuneStart(value[end]) {
			return value[:end]
		}
	}
	return ""
}

func (c Consumer) reject(ctx context.Context, msg amqp.Delivery, commit *int64, reason string) error {
	operation, cancel := context.WithTimeout(ctx, c.Config.OperationTimeout)
	defer cancel()
	fingerprint := ledger.RawDigest(msg.Body)
	err := c.Target.RecordRejection(operation, fingerprint, boundedText(msg.MessageId, 250),
		boundedText(reason, 500), commit)
	if err != nil {
		return c.retry(ctx, msg, err)
	}
	if err := msg.Ack(false); err != nil {
		return fmt.Errorf("confirm quarantined message: %w", err)
	}
	return nil
}

func (c Consumer) retry(ctx context.Context, msg amqp.Delivery, cause error) error {
	c.Logger.Warn("projection attempt failed", "message", boundedText(msg.MessageId, 250), "error", cause)
	if err := wait(ctx, c.Config.RetryInterval); err != nil {
		return err
	}
	if err := msg.Nack(false, true); err != nil {
		return fmt.Errorf("requeue transient delivery: %w", err)
	}
	return nil
}
