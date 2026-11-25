package audit

import (
	"context"
	"fmt"

	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Service struct {
	primary *pgxpool.Pool
	target  *pgxpool.Pool
}

func New(primary, target *pgxpool.Pool) *Service {
	return &Service{primary: primary, target: target}
}

func (r Request) validate() error {
	if r.After < 0 || r.ScanLimit < 1 || r.ScanLimit > 1024 ||
		r.DifferenceLimit < 1 || r.DifferenceLimit > 200 {
		return fmt.Errorf("%w: invalid reconciliation limits", identity.ErrInvalid)
	}
	if r.Through != nil && *r.Through < r.After {
		return fmt.Errorf("%w: inverted reconciliation window", identity.ErrInvalid)
	}
	return nil
}

func (s *Service) Inspect(ctx context.Context, request Request) (Report, error) {
	if err := request.validate(); err != nil {
		return Report{}, err
	}
	options := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	primary, err := s.primary.BeginTx(ctx, options)
	if err != nil {
		return Report{}, fmt.Errorf("begin source reconciliation snapshot: %w", err)
	}
	defer primary.Rollback(ctx)

	report := Report{Counts: map[string]int{}, Differences: []Difference{}}
	err = primary.QueryRow(ctx, `SELECT last_commit FROM acceptance_clock WHERE singleton`).
		Scan(&report.PrimaryWatermark)
	if err != nil {
		return Report{}, fmt.Errorf("pin source reconciliation watermark: %w", err)
	}
	through := report.PrimaryWatermark
	if request.Through != nil {
		through = *request.Through
	}
	if through > report.PrimaryWatermark || request.After > through {
		return Report{}, fmt.Errorf("%w: reconciliation end exceeds committed watermark", identity.ErrInvalid)
	}
	last := request.After + min(int64(request.ScanLimit), through-request.After)
	report.Requested = Window{After: request.After, Through: through}
	report.Scanned = Window{After: request.After, Through: last}
	if last < through {
		report.NextAfter = &last
	}

	authority, err := primaryRows(ctx, primary, report.Scanned)
	if err != nil {
		return Report{}, err
	}
	legacy, err := legacyRows(ctx, primary, report.Scanned)
	if err != nil {
		return Report{}, err
	}
	if err := primary.Commit(ctx); err != nil {
		return Report{}, fmt.Errorf("finish source reconciliation snapshot: %w", err)
	}

	target, err := s.target.BeginTx(ctx, options)
	if err != nil {
		return Report{}, fmt.Errorf("begin target reconciliation snapshot: %w", err)
	}
	defer target.Rollback(ctx)
	projected, err := targetRows(ctx, target, report.Scanned)
	if err != nil {
		return Report{}, err
	}
	receipts, err := receiptRows(ctx, target, report.Scanned)
	if err != nil {
		return Report{}, err
	}
	if err := target.Commit(ctx); err != nil {
		return Report{}, fmt.Errorf("finish target reconciliation snapshot: %w", err)
	}

	report.Expected = len(authority)
	report.LegacyRows = len(legacy)
	report.TargetRows = len(projected)
	report.ReceiptRows = len(receipts)
	for after := report.Scanned.After; after < report.Scanned.Through; after++ {
		commit := after + 1
		base, hasBase := authority[commit]
		old, hasLegacy := legacy[commit]
		newer, hasTarget := projected[commit]
		receipt, hasReceipt := receipts[commit]
		if !hasBase {
			addOrphans(&report, request.DifferenceLimit, commit, old, newer, receipt, hasLegacy, hasTarget, hasReceipt)
			continue
		}
		count := len(report.Differences) + report.Omitted
		checkLegacy(&report, request.DifferenceLimit, base, old, hasLegacy)
		checkProjection(&report, request.DifferenceLimit, base, newer, receipt, hasTarget, hasReceipt)
		if len(report.Differences)+report.Omitted == count {
			report.Matched++
		}
	}
	return report, nil
}

func addOrphans(report *Report, limit int, commit int64, legacy, target physical, receipt ledger.Reference,
	hasLegacy, hasTarget, hasReceipt bool) {
	report.add(Difference{Commit: commit, Kind: AuthorityGap}, limit)
	if hasLegacy {
		report.add(Difference{Commit: commit, Kind: OrphanLegacy, ActualID: legacy.Ref.EventID}, limit)
	}
	if hasTarget {
		report.add(Difference{Commit: commit, Kind: OrphanProjection, ActualID: target.Ref.EventID}, limit)
	}
	if hasReceipt {
		report.add(Difference{Commit: commit, Kind: OrphanReceipt, ActualID: receipt.EventID}, limit)
	}
}

func checkLegacy(report *Report, limit int, entry primaryRow, legacy physical, exists bool) {
	event := entry.Event
	diff := Difference{Commit: event.Ref.Commit, ExpectedID: event.Ref.EventID, ExpectedDigest: event.Digest}
	if event.Invalid != "" {
		diff.Kind = AuthorityInvalid
		diff.Detail = event.Invalid
		report.add(diff, limit)
	}
	if !exists {
		diff.Kind = LegacyMissing
		diff.Detail = ""
		report.add(diff, limit)
		return
	}
	if legacy.Ref != event.Ref || legacy.Key != event.Key || legacy.Digest != event.Digest || legacy.Invalid != "" {
		diff.Kind = LegacyMismatch
		diff.Detail = legacy.Invalid
		diff.ActualDigest = legacy.Digest
		diff.ActualID = legacy.Ref.EventID
		report.add(diff, limit)
	}
}

func checkProjection(report *Report, limit int, entry primaryRow, target physical, receipt ledger.Reference,
	hasTarget, hasReceipt bool) {
	event := entry.Event
	diff := Difference{Commit: event.Ref.Commit, ExpectedID: event.Ref.EventID, ExpectedDigest: event.Digest}
	switch {
	case !hasTarget && hasReceipt:
		diff.Kind = ReceiptWithoutProjection
		diff.ActualID = receipt.EventID
		report.add(diff, limit)
	case !hasTarget:
		diff.Kind = AwaitingProjection
		if entry.Outbox == "published" {
			diff.Kind = UnconfirmedPublish
		}
		diff.Detail = entry.Outbox
		report.add(diff, limit)
	default:
		if target.Ref != event.Ref || target.Key != event.Key || target.Boot != event.Boot ||
			target.Digest != event.Digest || target.Revision != event.Revision ||
			!target.ReceivedAt.Equal(event.ReceivedAt) || target.Invalid != "" {
			diff.Kind = TargetMismatch
			diff.ActualID = target.Ref.EventID
			diff.ActualDigest = target.Digest
			diff.Detail = target.Invalid
			report.add(diff, limit)
		}
		if !hasReceipt {
			report.add(Difference{Commit: diff.Commit, Kind: ProjectionWithoutReceipt, ExpectedID: diff.ExpectedID}, limit)
		} else if receipt != event.Ref || receipt != target.Ref {
			report.add(Difference{Commit: diff.Commit, Kind: ReceiptMismatch, ExpectedID: diff.ExpectedID,
				ActualID: receipt.EventID}, limit)
		}
	}
}
