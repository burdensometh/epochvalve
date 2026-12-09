package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

const usage = `epochvalve <command>

  init               initialize both databases and the durable RabbitMQ topology
  gateway            serve HTTP admission, reading, route control and reconciliation
  publisher          deliver committed outbox references to RabbitMQ
  consumer           apply references to the independent target database
  queues             display observable RabbitMQ partition counts
  ingest             submit standard newline-delimited device events
  status             show gateway, route and transport state
  backfill-legacy    restore missing legacy facts from confirmed target evidence
`

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	err := run(ctx, log, os.Args[1], os.Args[2:])
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Error("command failed", "command", os.Args[1], "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, log *slog.Logger, command string, args []string) error {
	switch command {
	case "help", "-h", "--help":
		fmt.Print(usage)
		return nil
	case "ingest":
		return runIngest(ctx, args, os.Stdin, os.Stdout)
	case "status":
		return runStatus(ctx, args, os.Stdout)
	case "queues":
		return runQueues(ctx, args, os.Stdout)
	case "backfill-legacy":
		return runBackfill(ctx, log, args)
	case "init", "gateway", "publisher", "consumer":
	default:
		return fmt.Errorf("unknown command %q", command)
	}
	if len(args) != 0 {
		return fmt.Errorf("%s takes configuration from environment", command)
	}
	config, err := readSettings(command)
	if err != nil {
		return err
	}

	primary, err := openPool(ctx, "primary", config.Primary, config.MaxConnections, true)
	if err != nil {
		return err
	}
	defer primary.Close()
	if command == "publisher" {
		return startPublisher(ctx, log, config, primary)
	}
	target, err := openPool(ctx, "target", config.Target, config.MaxConnections, command != "gateway")
	if err != nil {
		return err
	}
	defer target.Close()

	switch command {
	case "init":
		return initialize(ctx, log, config, primary, target)
	case "gateway":
		return serveGateway(ctx, log, config, primary, target)
	case "consumer":
		return startConsumer(ctx, log, config, primary, target)
	default:
		return errors.New("unreachable service command")
	}
}
