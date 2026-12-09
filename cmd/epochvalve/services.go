package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"epochvalve/internal/audit"
	"epochvalve/internal/control"
	"epochvalve/internal/delivery"
	"epochvalve/internal/gateway"
	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
	"github.com/jackc/pgx/v5/pgxpool"
)

func serveGateway(ctx context.Context, log *slog.Logger, config settings, primaryPool, targetPool *pgxpool.Pool) error {
	primary := ledger.NewPrimary(primaryPool)
	target := ledger.NewTarget(targetPool)
	// The degraded boundary certificate and read journal live in the target.
	// The registered migration creates them during `init`; this idempotent
	// ensure also covers a gateway started against an already initialised
	// target that has not run the newest migration.
	schemaCtx, schemaCancel := context.WithTimeout(ctx, 15*time.Second)
	if err := target.EnsureDegradedSchema(schemaCtx); err != nil {
		log.Warn("degraded read schema not ready; boundary degradation may be unavailable", "error", err)
	} else {
		log.Info("degraded boundary schema ready")
	}
	schemaCancel()
	service := &gateway.Service{
		Identity: identity.NewStore(primaryPool),
		Primary:  primary, Target: target,
		Control: control.New(primaryPool, primary, target),
		Audit:   audit.New(primaryPool, targetPool),
		Logger:  log,
	}
	server := &http.Server{
		Addr:              config.Listen,
		Handler:           service.Handler(),
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      16 * time.Second,
		IdleTimeout:       45 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	finished := make(chan error, 1)
	go func() {
		finished <- server.ListenAndServe()
	}()
	log.Info("gateway started", "listen", config.Listen)
	select {
	case err := <-finished:
		if !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serve gateway: %w", err)
		}
		return nil
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			server.Close()
			return fmt.Errorf("drain gateway: %w", err)
		}
		<-finished
		return nil
	}
}

func startPublisher(ctx context.Context, log *slog.Logger, config settings, primary *pgxpool.Pool) error {
	publisher := delivery.Publisher{
		Primary: ledger.NewPrimary(primary), Config: config.Delivery, Holder: config.Member, Logger: log,
	}
	return delivery.Serve(ctx, config.Broker, "publisher", log, publisher.Run)
}

func startConsumer(ctx context.Context, log *slog.Logger, config settings, primary, target *pgxpool.Pool) error {
	consumer := delivery.Consumer{
		Primary: ledger.NewPrimary(primary), Target: ledger.NewTarget(target), Config: config.Delivery,
		Member: config.Member, Logger: log,
	}
	return delivery.Serve(ctx, config.Broker, "consumer", log, consumer.Run)
}

func runQueues(ctx context.Context, args []string, out io.Writer) error {
	if len(args) != 0 {
		return errors.New("queues takes configuration from environment")
	}
	config, err := readSettings("queues")
	if err != nil {
		return err
	}
	conn, err := delivery.Dial(ctx, config.Broker)
	if err != nil {
		return err
	}
	defer conn.Close()
	states, err := config.Delivery.QueueStates(conn)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(states)
}
