package delivery

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type Runner func(context.Context, *amqp.Connection) error

func Dial(ctx context.Context, uri string) (*amqp.Connection, error) {
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	var transport net.Conn
	config := amqp.Config{
		Heartbeat: 10 * time.Second,
		Dial: func(network, address string) (net.Conn, error) {
			connection, err := dialer.DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			if err := connection.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
				connection.Close()
				return nil, err
			}
			transport = connection
			return connection, nil
		},
	}
	conn, err := amqp.DialConfig(uri, config)
	if err != nil {
		return nil, fmt.Errorf("open RabbitMQ connection: %w", err)
	}
	if err := transport.SetDeadline(time.Time{}); err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}

func Serve(ctx context.Context, uri, role string, logger *slog.Logger, run Runner) error {
	streak := 0
	for ctx.Err() == nil {
		started := time.Now()
		conn, err := Dial(ctx, uri)
		if err == nil {
			err = run(ctx, conn)
			conn.Close()
		}
		if ctx.Err() != nil {
			break
		}
		if time.Since(started) >= 30*time.Second {
			streak = 0
		}
		streak++
		delay := delayFor(200*time.Millisecond, streak)
		logger.Warn("broker session will reconnect", "role", role, "delay", delay, "error", err)
		if err := wait(ctx, delay); err != nil {
			break
		}
	}
	return ctx.Err()
}
