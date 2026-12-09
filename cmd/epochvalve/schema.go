package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"epochvalve/internal/backfill"
	"epochvalve/internal/control"
	"epochvalve/internal/delivery"
	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

type migration struct {
	Name string
	SQL  string
}

func initialize(ctx context.Context, log *slog.Logger, config settings, primary, target *pgxpool.Pool) error {
	source := []migration{
		{Name: "001-identity", SQL: identity.Schema},
		{Name: "002-acceptance", SQL: ledger.PrimarySchema},
		{Name: "003-control", SQL: control.Schema},
		{Name: "004-recovery", SQL: ledger.RecoverySchema},
		{Name: "005-legacy-backfill", SQL: backfill.Schema},
	}
	destination := []migration{{Name: "001-projection", SQL: ledger.TargetSchema}}
	if err := applyMigrations(ctx, primary, source); err != nil {
		return fmt.Errorf("initialize authority: %w", err)
	}
	if err := applyMigrations(ctx, target, destination); err != nil {
		return fmt.Errorf("initialize projection: %w", err)
	}

	brokerCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	conn, err := dialUntilReady(brokerCtx, config.Broker)
	if err != nil {
		return err
	}
	defer conn.Close()
	channel, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open topology initializer: %w", err)
	}
	defer channel.Close()
	if err := config.Delivery.Declare(channel); err != nil {
		return err
	}
	log.Info("initialized authority, projection and broker", "partitions", config.Delivery.Partitions)
	return nil
}

func dialUntilReady(ctx context.Context, uri string) (*amqp.Connection, error) {
	for {
		conn, err := delivery.Dial(ctx, uri)
		if err == nil {
			return conn, nil
		}
		timer := time.NewTimer(400 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, fmt.Errorf("RabbitMQ did not become ready: %w", ctx.Err())
		case <-timer.C:
		}
	}
}

func applyMigrations(ctx context.Context, pool *pgxpool.Pool, migrations []migration) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin schema initialization: %w", err)
	}
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(13384601)")
	if err != nil {
		return fmt.Errorf("lock schema initialization: %w", err)
	}
	_, err = tx.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS epochvalve_schema (
			name text PRIMARY KEY,
			digest text NOT NULL CHECK (length(digest)=64),
			applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
		)`)
	if err != nil {
		return fmt.Errorf("create schema registry: %w", err)
	}
	for _, step := range migrations {
		if err := applyMigration(ctx, tx, step); err != nil {
			return err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit schema initialization: %w", err)
	}
	return nil
}

func applyMigration(ctx context.Context, tx pgx.Tx, step migration) error {
	digest := ledger.RawDigest([]byte(step.SQL))
	var recorded string
	err := tx.QueryRow(ctx, `SELECT digest FROM epochvalve_schema WHERE name=$1`, step.Name).Scan(&recorded)
	switch {
	case err == nil && digest != recorded:
		return fmt.Errorf("applied schema %s has a different checksum", step.Name)
	case err == nil:
		return nil
	case !errors.Is(err, pgx.ErrNoRows):
		return fmt.Errorf("read schema revision %s: %w", step.Name, err)
	}
	if _, err := tx.Exec(ctx, step.SQL); err != nil {
		return fmt.Errorf("apply schema revision %s: %w", step.Name, err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO epochvalve_schema(name,digest) VALUES ($1,$2)`, step.Name, digest); err != nil {
		return fmt.Errorf("record schema revision %s: %w", step.Name, err)
	}
	return nil
}
