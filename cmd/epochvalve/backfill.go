package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"

	"epochvalve/internal/backfill"
)

// runBackfill implements the operator-facing target -> legacy repair command.
//
//	epochvalve backfill-legacy [flags]
//
// The command connects directly to the configured primary (legacy) and target
// (projection) databases. It plans against the confirmed target receipt set in
// the selected commit window and, unless --plan is given, restores the missing
// legacy facts. Conflicting same-identity records are reported and never
// modified. Re-running the same scope is idempotent thanks to the append-only
// backfill journal and content re-checks.
func runBackfill(ctx context.Context, log *slog.Logger, args []string) error {
	flags := flag.NewFlagSet("backfill-legacy", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	id := flags.String("id", "", "repair request id (default: deterministic id derived from the scope)")
	after := flags.Int64("after", 0, "exclusive lower commit boundary")
	through := flags.Int64("through", 0, "inclusive upper commit boundary (0 = current primary watermark)")
	tenant := flags.String("tenant", "", "optional tenant filter (requires --source)")
	source := flags.String("source", "", "optional source filter (requires --tenant)")
	reason := flags.String("reason", "legacy backfill before rollback drill", "audit reason recorded with the request")
	planOnly := flags.Bool("plan", false, "report the classification without writing or recording a journal")
	failOnConflict := flags.Bool("fail-on-conflict", false, "exit with code 3 when the scope contains identity conflicts")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("backfill-legacy takes only flags")
	}

	config, err := readSettings("gateway")
	if err != nil {
		return err
	}
	primary, err := openPool(ctx, "primary", config.Primary, config.MaxConnections, true)
	if err != nil {
		return err
	}
	defer primary.Close()
	target, err := openPool(ctx, "target", config.Target, config.MaxConnections, true)
	if err != nil {
		return err
	}
	defer target.Close()

	input := backfill.Input{
		ID:      *id,
		After:   *after,
		Through: *through,
		Tenant:  *tenant,
		Source:  *source,
		Reason:  *reason,
		Apply:   !*planOnly,
	}
	report, err := backfill.New(primary, target).Run(ctx, input)
	if err != nil {
		return err
	}

	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(report); err != nil {
		return fmt.Errorf("encode backfill report: %w", err)
	}
	log.Info("legacy backfill finished",
		"id", report.Request.ID, "after", report.Window.After, "through", report.Window.Through,
		"candidates", report.Candidates, "counts", report.Counts, "conflicts", len(report.Conflicts),
		"apply", report.Apply)

	if *failOnConflict && len(report.Conflicts) > 0 {
		os.Exit(3)
	}
	return nil
}
