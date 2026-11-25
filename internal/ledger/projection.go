package ledger

import (
	"context"
	"errors"
	"fmt"
	"time"

	"epochvalve/internal/identity"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Target struct {
	pool *pgxpool.Pool
}

func NewTarget(pool *pgxpool.Pool) *Target {
	return &Target{pool: pool}
}

type Projection struct {
	Reference
	AlreadyPresent bool      `json:"already_present"`
	CommittedAt    time.Time `json:"committed_at"`
}

func (t *Target) Project(ctx context.Context, event Event) (Projection, error) {
	if err := event.Validate(); err != nil {
		return Projection{}, err
	}
	payload, _, err := event.Body.Encode()
	if err != nil {
		return Projection{}, err
	}

	tx, err := t.pool.Begin(ctx)
	if err != nil {
		return Projection{}, fmt.Errorf("begin target projection: %w", err)
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(ctx, `
		INSERT INTO projected_frames(event_id,commit_no,tenant,source,epoch,sequence,
			boot,body,digest,route_revision,accepted_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
		ON CONFLICT DO NOTHING`,
		event.Reference.EventID, event.Commit, event.Tenant, event.Source, event.Epoch, event.Sequence,
		event.Boot, payload, event.Digest, event.RouteRevision, event.AcceptedAt)
	if err != nil {
		return Projection{}, fmt.Errorf("write target event: %w", err)
	}
	existing := tag.RowsAffected() == 0
	if existing {
		if err := checkReplay(ctx, tx, event); err != nil {
			return Projection{}, err
		}
	}
	if err := upsertTargetHead(ctx, tx, event); err != nil {
		return Projection{}, err
	}
	stamp, err := insertReceipt(ctx, tx, event)
	if err != nil {
		return Projection{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Projection{}, fmt.Errorf("commit projection and receipt: %w", err)
	}
	return Projection{Reference: event.Reference, AlreadyPresent: existing, CommittedAt: stamp}, nil
}

func checkReplay(ctx context.Context, tx pgx.Tx, incoming Event) error {
	row := tx.QueryRow(ctx, "SELECT "+targetColumns+`
		FROM projected_frames p WHERE p.event_id=$1 FOR KEY SHARE`, incoming.Reference.EventID)
	existing, err := readEvent(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: natural key or commit already belongs to another row", ErrProjectionConflict)
	}
	if err != nil {
		return fmt.Errorf("read conflicting target event: %w", err)
	}
	if err := existing.Validate(); err != nil {
		return fmt.Errorf("%w: target row has invalid payload or identity: %v", ErrProjectionConflict, err)
	}
	if existing.Reference != incoming.Reference || existing.Key != incoming.Key ||
		existing.Digest != incoming.Digest || existing.Boot != incoming.Boot ||
		existing.RouteRevision != incoming.RouteRevision || !existing.AcceptedAt.Equal(incoming.AcceptedAt) {
		return fmt.Errorf("%w: target identity already stores a different event", ErrProjectionConflict)
	}
	return nil
}

func upsertTargetHead(ctx context.Context, tx pgx.Tx, event Event) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO projected_heads(tenant,source,epoch,sequence,event_id)
		VALUES ($1,$2,$3,$4,$5)
		ON CONFLICT (tenant,source) DO UPDATE
		SET epoch=excluded.epoch,sequence=excluded.sequence,event_id=excluded.event_id
		WHERE (excluded.epoch,excluded.sequence) >
			(projected_heads.epoch,projected_heads.sequence)`,
		event.Tenant, event.Source, event.Epoch, event.Sequence, event.Reference.EventID)
	if err != nil {
		return fmt.Errorf("advance projected device head: %w", err)
	}
	return nil
}

func insertReceipt(ctx context.Context, tx pgx.Tx, event Event) (time.Time, error) {
	_, err := tx.Exec(ctx, `
		INSERT INTO projection_receipts(commit_no,event_id)
		VALUES ($1,$2) ON CONFLICT DO NOTHING`, event.Commit, event.Reference.EventID)
	if err != nil {
		return time.Time{}, fmt.Errorf("write target receipt: %w", err)
	}
	var receiptID string
	var at time.Time
	err = tx.QueryRow(ctx, `
		SELECT event_id,committed_at FROM projection_receipts WHERE commit_no=$1`,
		event.Commit).Scan(&receiptID, &at)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, fmt.Errorf("%w: event already has another commit receipt", ErrProjectionConflict)
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("read target receipt: %w", err)
	}
	if receiptID != event.Reference.EventID {
		return time.Time{}, fmt.Errorf("%w: commit receipt refers to another event", ErrProjectionConflict)
	}
	return at, nil
}

type Rejection struct {
	Fingerprint string    `json:"fingerprint"`
	MessageID   string    `json:"message_id"`
	Reason      string    `json:"reason"`
	Occurrences int       `json:"occurrences"`
	FirstSeen   time.Time `json:"first_seen"`
	LastSeen    time.Time `json:"last_seen"`
}

func (t *Target) RecordRejection(ctx context.Context, fingerprint, messageID, reason string) error {
	_, err := t.pool.Exec(ctx, `
		INSERT INTO delivery_rejections(fingerprint,message_id,reason) VALUES ($1,$2,$3)
		ON CONFLICT (fingerprint) DO UPDATE SET
			occurrences=delivery_rejections.occurrences+1,last_seen=clock_timestamp(),
			reason=excluded.reason`, fingerprint, messageID, reason)
	if err != nil {
		return fmt.Errorf("store rejected delivery: %w", err)
	}
	return nil
}

func (t *Target) Rejections(ctx context.Context, limit int) ([]Rejection, error) {
	if limit < 1 || limit > 100 {
		return nil, fmt.Errorf("%w: invalid rejection page", identity.ErrInvalid)
	}
	rows, err := t.pool.Query(ctx, `
		SELECT fingerprint,message_id,reason,occurrences,first_seen,last_seen
		FROM delivery_rejections ORDER BY last_seen DESC,fingerprint LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("query delivery rejections: %w", err)
	}
	defer rows.Close()
	result := make([]Rejection, 0, limit)
	for rows.Next() {
		var rejection Rejection
		if err := rows.Scan(&rejection.Fingerprint, &rejection.MessageID, &rejection.Reason,
			&rejection.Occurrences, &rejection.FirstSeen, &rejection.LastSeen); err != nil {
			return nil, fmt.Errorf("decode delivery rejection: %w", err)
		}
		result = append(result, rejection)
	}
	return result, rows.Err()
}
