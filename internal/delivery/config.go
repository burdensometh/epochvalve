package delivery

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

var topologyName = regexp.MustCompile("^[a-z][a-z0-9.-]{0,47}$")

type Config struct {
	Name             string
	Partitions       int
	Prefetch         int
	OutboxBatch      int
	Lease            time.Duration
	PollInterval     time.Duration
	RetryInterval    time.Duration
	OperationTimeout time.Duration
}

func DefaultConfig(name string, partitions int) Config {
	return Config{
		Name:             name,
		Partitions:       partitions,
		Prefetch:         8,
		OutboxBatch:      12,
		Lease:            90 * time.Second,
		PollInterval:     100 * time.Millisecond,
		RetryInterval:    250 * time.Millisecond,
		OperationTimeout: 3 * time.Second,
	}
}

func (c Config) Validate() error {
	if !topologyName.MatchString(c.Name) || c.Partitions < 1 || c.Partitions > 16 {
		return errors.New("invalid RabbitMQ topology name or partition count")
	}
	if c.Prefetch < 1 || c.Prefetch > 100 || c.OutboxBatch < 1 || c.OutboxBatch > 100 {
		return errors.New("invalid prefetch or outbox batch")
	}
	if c.OperationTimeout < time.Second || c.OperationTimeout > 30*time.Second ||
		c.Lease < time.Second || c.Lease > 5*time.Minute ||
		c.OperationTimeout > c.Lease/time.Duration(2*c.OutboxBatch) {
		return errors.New("outbox lease cannot cover configured confirmation budget")
	}
	if c.PollInterval <= 0 || c.RetryInterval <= 0 || c.RetryInterval > 30*time.Second {
		return errors.New("invalid polling or retry interval")
	}
	return nil
}

func (c Config) exchange() string {
	return c.Name + ".accepted"
}

func (c Config) queue(partition int) string {
	return c.Name + ".projection." + strconv.Itoa(partition)
}

func routing(partition int) string {
	return "partition." + strconv.Itoa(partition)
}

func (c Config) Partition(commit int64) int {
	return int((commit - 1) % int64(c.Partitions))
}

func (c Config) Declare(ch *amqp.Channel) error {
	if err := ch.ExchangeDeclare(c.exchange(), "direct", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare event exchange: %w", err)
	}
	for i := 0; i < c.Partitions; i++ {
		if _, err := ch.QueueDeclare(c.queue(i), true, false, false, false, nil); err != nil {
			return fmt.Errorf("declare queue for partition %d: %w", i, err)
		}
		if err := ch.QueueBind(c.queue(i), routing(i), c.exchange(), false, nil); err != nil {
			return fmt.Errorf("bind queue for partition %d: %w", i, err)
		}
	}
	return nil
}

type QueueState struct {
	Partition int `json:"partition"`
	Messages  int `json:"messages"`
	Consumers int `json:"consumers"`
}

func (c Config) QueueStates(conn *amqp.Connection) ([]QueueState, error) {
	channel, err := conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("open topology observation channel: %w", err)
	}
	defer channel.Close()
	result := make([]QueueState, 0, c.Partitions)
	for i := 0; i < c.Partitions; i++ {
		queue, err := channel.QueueInspect(c.queue(i))
		if err != nil {
			return nil, fmt.Errorf("inspect queue %d: %w", i, err)
		}
		result = append(result, QueueState{Partition: i, Messages: queue.Messages, Consumers: queue.Consumers})
	}
	return result, nil
}

func delayFor(base time.Duration, attempt int) time.Duration {
	exponent := min(max(0, attempt-1), 10)
	return time.Duration(min(float64(30*time.Second), float64(base)*math.Exp2(float64(exponent))))
}

func wait(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
