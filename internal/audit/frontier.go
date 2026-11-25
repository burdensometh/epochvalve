package audit

import (
	"context"
	"fmt"

	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
	"github.com/jackc/pgx/v5"
)

type Stores struct {
	Authority int64 `json:"authority"`
	Legacy    int64 `json:"legacy"`
	Target    int64 `json:"target"`
	Receipts  int64 `json:"receipts"`
}

type Frontier struct {
	PrimaryWatermark int64              `json:"primary_watermark"`
	Maxima           Stores             `json:"maxima"`
	Prefix           Stores             `json:"prefix_counts"`
	TargetAhead      int64              `json:"target_ahead"`
	ReceiptsAhead    int64              `json:"receipts_ahead"`
	AheadRows        []ledger.Reference `json:"ahead_rows"`
	AheadReceipts    []ledger.Reference `json:"ahead_receipts"`
	Flags            []string           `json:"flags"`
}

func (s *Service) InspectFrontier(ctx context.Context, limit int) (Frontier, error) {
	if limit < 1 || limit > 200 {
		return Frontier{}, fmt.Errorf("%w: invalid frontier sample limit", identity.ErrInvalid)
	}
	var result Frontier
	if err := s.readAuthorityFrontier(ctx, &result); err != nil {
		return Frontier{}, err
	}
	if err := s.readTargetFrontier(ctx, limit, &result); err != nil {
		return Frontier{}, err
	}
	result.Flags = frontierFlags(result)
	return result, nil
}

func (s *Service) readAuthorityFrontier(ctx context.Context, result *Frontier) error {
	options := pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead}
	primary, err := s.primary.BeginTx(ctx, options)
	if err != nil {
		return fmt.Errorf("begin primary frontier: %w", err)
	}
	defer primary.Rollback(ctx)
	err = primary.QueryRow(ctx, `SELECT last_commit FROM acceptance_clock WHERE singleton`).
		Scan(&result.PrimaryWatermark)
	if err != nil {
		return fmt.Errorf("read authoritative frontier: %w", err)
	}
	err = primary.QueryRow(ctx, `
		SELECT coalesce(max(commit_no),0),count(*) FILTER (WHERE commit_no<=$1)
		FROM admissions`, result.PrimaryWatermark).Scan(&result.Maxima.Authority, &result.Prefix.Authority)
	if err != nil {
		return fmt.Errorf("measure admissions frontier: %w", err)
	}
	err = primary.QueryRow(ctx, `
		SELECT coalesce(max(commit_no),0),count(*) FILTER (WHERE commit_no<=$1)
		FROM legacy_frames`, result.PrimaryWatermark).Scan(&result.Maxima.Legacy, &result.Prefix.Legacy)
	if err != nil {
		return fmt.Errorf("measure legacy frontier: %w", err)
	}
	if err := primary.Commit(ctx); err != nil {
		return fmt.Errorf("finish primary frontier: %w", err)
	}
	return nil
}

func (s *Service) readTargetFrontier(ctx context.Context, limit int, result *Frontier) error {
	options := pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead}
	target, err := s.target.BeginTx(ctx, options)
	if err != nil {
		return fmt.Errorf("begin target frontier: %w", err)
	}
	defer target.Rollback(ctx)
	err = target.QueryRow(ctx, `
		SELECT coalesce(max(commit_no),0),count(*) FILTER (WHERE commit_no<=$1),
			count(*) FILTER (WHERE commit_no>$1)
		FROM projected_frames`, result.PrimaryWatermark).
		Scan(&result.Maxima.Target, &result.Prefix.Target, &result.TargetAhead)
	if err != nil {
		return fmt.Errorf("measure target frontier: %w", err)
	}
	err = target.QueryRow(ctx, `
		SELECT coalesce(max(commit_no),0),count(*) FILTER (WHERE commit_no<=$1),
			count(*) FILTER (WHERE commit_no>$1)
		FROM projection_receipts`, result.PrimaryWatermark).
		Scan(&result.Maxima.Receipts, &result.Prefix.Receipts, &result.ReceiptsAhead)
	if err != nil {
		return fmt.Errorf("measure receipt frontier: %w", err)
	}
	result.AheadRows, err = readAhead(ctx, target, `
		SELECT commit_no,event_id FROM projected_frames WHERE commit_no>$1
		ORDER BY commit_no LIMIT $2`, result.PrimaryWatermark, limit)
	if err != nil {
		return fmt.Errorf("sample ahead target rows: %w", err)
	}
	result.AheadReceipts, err = readAhead(ctx, target, `
		SELECT commit_no,event_id FROM projection_receipts WHERE commit_no>$1
		ORDER BY commit_no LIMIT $2`, result.PrimaryWatermark, limit)
	if err != nil {
		return fmt.Errorf("sample ahead target receipts: %w", err)
	}
	if err := target.Commit(ctx); err != nil {
		return fmt.Errorf("finish target frontier: %w", err)
	}
	return nil
}

func readAhead(ctx context.Context, tx pgx.Tx, query string, watermark int64, limit int) ([]ledger.Reference, error) {
	rows, err := tx.Query(ctx, query, watermark, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]ledger.Reference, 0, limit)
	for rows.Next() {
		var ref ledger.Reference
		if err := rows.Scan(&ref.Commit, &ref.EventID); err != nil {
			return nil, err
		}
		result = append(result, ref)
	}
	return result, rows.Err()
}

func frontierFlags(result Frontier) []string {
	flags := make([]string, 0, 5)
	if result.Maxima.Authority != result.PrimaryWatermark ||
		result.Prefix.Authority != result.PrimaryWatermark {
		flags = append(flags, "authority_clock_mismatch")
	}
	if result.Maxima.Legacy != result.Maxima.Authority || result.Prefix.Legacy != result.Prefix.Authority {
		flags = append(flags, "legacy_frontier_differs")
	}
	if result.Prefix.Target < result.Prefix.Authority {
		flags = append(flags, "target_prefix_incomplete")
	}
	if result.Prefix.Receipts != result.Prefix.Target {
		flags = append(flags, "receipt_count_differs")
	}
	if result.TargetAhead != 0 || result.ReceiptsAhead != 0 {
		flags = append(flags, "target_ahead_of_primary_snapshot")
	}
	return flags
}
