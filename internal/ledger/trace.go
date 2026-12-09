package ledger

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

type TransportTrace struct {
	Reference
	Epoch              int64      `json:"epoch"`
	Sequence           int64      `json:"sequence"`
	AcceptedAt         time.Time  `json:"accepted_at"`
	RouteRevision      int64      `json:"route_revision"`
	OutboxState        string     `json:"outbox_state"`
	OutboxAttempts     int        `json:"outbox_attempts"`
	PublishRecordedAt  *time.Time `json:"publish_recorded_at,omitempty"`
	LastOutboxError    *string    `json:"last_outbox_error,omitempty"`
	TargetEventID      *string    `json:"target_event_id,omitempty"`
	TargetProjectedAt  *time.Time `json:"target_projected_at,omitempty"`
	ReceiptEventID     *string    `json:"receipt_event_id,omitempty"`
	ReceiptFingerprint *string    `json:"receipt_content_fingerprint,omitempty"`
	ConfirmationMode   string     `json:"confirmation_mode,omitempty"`
	TargetProcessedAt  *time.Time `json:"target_processed_at,omitempty"`
	State              string     `json:"state"`
}

func Trace(ctx context.Context, primary *Primary, target *Target, commit int64) (TransportTrace, error) {
	trace, err := primary.traceCommit(ctx, commit)
	if err != nil {
		return TransportTrace{}, err
	}
	if err := target.attachTrace(ctx, &trace); err != nil {
		return TransportTrace{}, err
	}
	trace.State = traceState(trace)
	return trace, nil
}

func (p *Primary) traceCommit(ctx context.Context, commit int64) (TransportTrace, error) {
	var trace TransportTrace
	err := p.pool.QueryRow(ctx, `
		SELECT a.commit_no,a.event_id,a.epoch,a.sequence,a.accepted_at,a.route_revision,
			coalesce(o.state,'missing'),coalesce(o.attempts,0),o.published_at,o.last_error
		FROM admissions a LEFT JOIN publish_outbox o USING (commit_no)
		WHERE a.commit_no=$1`, commit).Scan(&trace.Commit, &trace.EventID, &trace.Epoch, &trace.Sequence,
		&trace.AcceptedAt, &trace.RouteRevision, &trace.OutboxState, &trace.OutboxAttempts,
		&trace.PublishRecordedAt, &trace.LastOutboxError)
	if errors.Is(err, pgx.ErrNoRows) {
		return TransportTrace{}, ErrEventMissing
	}
	if err != nil {
		return TransportTrace{}, fmt.Errorf("observe accepted commit: %w", err)
	}
	return trace, nil
}

func (t *Target) attachTrace(ctx context.Context, trace *TransportTrace) error {
	err := t.pool.QueryRow(ctx, `
		SELECT p.event_id,p.projected_at,r.event_id,r.committed_at,r.content_fingerprint
		FROM (VALUES($1::bigint)) AS wanted(commit_no)
		LEFT JOIN projected_frames p USING (commit_no)
		LEFT JOIN projection_receipts r ON r.commit_no=wanted.commit_no`, trace.Commit).
		Scan(&trace.TargetEventID, &trace.TargetProjectedAt, &trace.ReceiptEventID,
			&trace.TargetProcessedAt, &trace.ReceiptFingerprint)
	if err != nil {
		return fmt.Errorf("observe projection commit: %w", err)
	}
	if trace.ReceiptEventID != nil {
		if trace.ReceiptFingerprint != nil {
			trace.ConfirmationMode = FingerprintConfirmed
		} else {
			trace.ConfirmationMode = ReferenceConfirmed
		}
	}
	return nil
}

func traceState(trace TransportTrace) string {
	switch {
	case trace.ReceiptEventID != nil && *trace.ReceiptEventID != trace.EventID:
		return "receipt_identity_conflict"
	case trace.TargetEventID != nil && *trace.TargetEventID != trace.EventID:
		return "projection_identity_conflict"
	case trace.TargetEventID != nil && trace.ReceiptEventID != nil:
		return "projected"
	case trace.TargetEventID != nil:
		return "projected_without_receipt"
	case trace.ReceiptEventID != nil:
		return "receipt_without_projection"
	case trace.OutboxState == "published":
		return "published_waiting_for_projection"
	case trace.OutboxState == "missing":
		return "outbox_missing"
	default:
		return "awaiting_publish"
	}
}
