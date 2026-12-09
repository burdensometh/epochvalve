package delivery

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"epochvalve/internal/ledger"
	amqp "github.com/rabbitmq/amqp091-go"
)

type Publisher struct {
	Primary *ledger.Primary
	Config  Config
	Holder  string
	Logger  *slog.Logger
}

type confirmChannel struct {
	channel *amqp.Channel
	returns <-chan amqp.Return
}

func newConfirmChannel(conn *amqp.Connection, config Config) (confirmChannel, error) {
	ch, err := conn.Channel()
	if err != nil {
		return confirmChannel{}, fmt.Errorf("open publishing channel: %w", err)
	}
	if err := config.Declare(ch); err != nil {
		ch.Close()
		return confirmChannel{}, err
	}
	if err := ch.Confirm(false); err != nil {
		ch.Close()
		return confirmChannel{}, fmt.Errorf("enable broker confirmations: %w", err)
	}
	return confirmChannel{channel: ch, returns: ch.NotifyReturn(make(chan amqp.Return, 1))}, nil
}

func (p Publisher) Run(ctx context.Context, conn *amqp.Connection) error {
	if err := p.Config.Validate(); err != nil {
		return err
	}
	if p.Holder == "" || p.Primary == nil || p.Logger == nil {
		return errors.New("publisher is missing required dependencies")
	}
	session, err := newConfirmChannel(conn, p.Config)
	if err != nil {
		return err
	}
	defer session.channel.Close()
	for ctx.Err() == nil {
		operation, cancel := context.WithTimeout(ctx, p.Config.OperationTimeout)
		jobs, err := p.Primary.Claim(operation, p.Holder, p.Config.OutboxBatch, p.Config.Lease)
		cancel()
		if err != nil {
			return err
		}
		if len(jobs) == 0 {
			if err := wait(ctx, p.Config.PollInterval); err != nil {
				return err
			}
			continue
		}
		if err := p.publishBatch(ctx, session, jobs); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (p Publisher) publishBatch(ctx context.Context, session confirmChannel, jobs []ledger.Lease) error {
	for i, job := range jobs {
		err := p.publishOne(ctx, session, job)
		if err == nil {
			continue
		}

		// The session may have an outstanding broker confirmation. Abandon it
		// before sending a different message so a late return cannot be reused.
		p.releaseBatch(ctx, jobs[i:], err.Error())
		return err
	}
	return nil
}

func (p Publisher) publishOne(ctx context.Context, session confirmChannel, job ledger.Lease) error {
	if !fingerprintPtn.MatchString(job.Digest) {
		return fmt.Errorf("commit %d cannot be published without a valid content fingerprint", job.Commit)
	}
	msg, err := NewFingerprintMessage(job.Reference, job.Digest)
	if err != nil {
		return err
	}
	publishCtx, cancel := context.WithTimeout(ctx, p.Config.OperationTimeout)
	confirmed, err := session.channel.PublishWithDeferredConfirmWithContext(publishCtx,
		p.Config.exchange(), routing(p.Config.Partition(job.Commit)), true, false, msg)
	if err != nil {
		cancel()
		return fmt.Errorf("send commit %d to RabbitMQ: %w", job.Commit, err)
	}
	ok, err := confirmed.WaitContext(publishCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("wait for broker confirm for %d: %w", job.Commit, err)
	}
	if !ok {
		return fmt.Errorf("broker negatively confirmed commit %d", job.Commit)
	}
	select {
	case returned, open := <-session.returns:
		if !open {
			return errors.New("broker returned-message channel closed")
		}
		return fmt.Errorf("broker returned message %q with reply %d", returned.MessageId, returned.ReplyCode)
	default:
	}
	storeCtx, stop := context.WithTimeout(ctx, p.Config.OperationTimeout)
	defer stop()
	err = p.Primary.Published(storeCtx, job)
	if errors.Is(err, ledger.ErrLeaseLost) {
		p.Logger.Info("confirmation belongs to superseded lease", "commit", job.Commit, "attempt", job.Attempts)
		return nil
	}
	return err
}

func (p Publisher) releaseBatch(ctx context.Context, jobs []ledger.Lease, reason string) {
	if ctx.Err() != nil {
		return
	}
	cleanup, cancel := context.WithTimeout(ctx, p.Config.OperationTimeout)
	defer cancel()
	for i, job := range jobs {
		delay := p.Config.PollInterval
		label := "previous claim interrupted"
		if i == 0 {
			delay = delayFor(p.Config.RetryInterval, job.Attempts)
			label = reason
		}
		err := p.Primary.Retry(cleanup, job, delay, label)
		if err != nil && !errors.Is(err, ledger.ErrLeaseLost) {
			p.Logger.Warn("outbox lease will expire", "commit", job.Commit, "error", err)
		}
	}
}
