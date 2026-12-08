package ledger

import (
	"context"
	"errors"
	"fmt"

	"epochvalve/internal/identity"
	"github.com/jackc/pgx/v5"
)

func (p *Primary) Event(ctx context.Context, commit int64) (Event, error) {
	row := p.pool.QueryRow(ctx, "SELECT "+primaryColumns+" FROM admissions a WHERE a.commit_no=$1", commit)
	event, err := readEvent(row)
	return eventResult(event, err)
}

func (p *Primary) EventByKey(ctx context.Context, key identity.Key) (Event, error) {
	if err := key.Validate(); err != nil {
		return Event{}, err
	}
	row := p.pool.QueryRow(ctx, "SELECT "+primaryColumns+" FROM admissions a WHERE a.event_id=$1", key.EventID())
	event, err := readEvent(row)
	return eventResult(event, err)
}

func (t *Target) Event(ctx context.Context, ref Reference) (Event, error) {
	row := t.pool.QueryRow(ctx, "SELECT "+targetColumns+`
		FROM projected_frames p WHERE p.event_id=$1 AND p.commit_no=$2`, ref.EventID, ref.Commit)
	event, err := readEvent(row)
	return eventResult(event, err)
}

func eventResult(event Event, err error) (Event, error) {
	if errors.Is(err, pgx.ErrNoRows) {
		return Event{}, ErrEventMissing
	}
	if err != nil {
		return Event{}, fmt.Errorf("read event: %w", err)
	}
	return event, nil
}

func (p *Primary) Watermark(ctx context.Context) (int64, error) {
	var last int64
	err := p.pool.QueryRow(ctx, `SELECT last_commit FROM acceptance_clock WHERE singleton`).Scan(&last)
	if err != nil {
		return 0, fmt.Errorf("read acceptance watermark: %w", err)
	}
	return last, nil
}

func (p *Primary) Current(ctx context.Context, device identity.Device) (Head, error) {
	if err := device.Validate(); err != nil {
		return Head{}, err
	}
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return Head{}, fmt.Errorf("begin current read: %w", err)
	}
	defer tx.Rollback(ctx)
	head := Head{Device: device}
	err = tx.QueryRow(ctx, `
		SELECT active_epoch FROM devices WHERE tenant=$1 AND source=$2`, device.Tenant, device.Source).
		Scan(&head.ActiveEpoch)
	if errors.Is(err, pgx.ErrNoRows) {
		return Head{}, identity.ErrDevice
	}
	if err != nil {
		return Head{}, fmt.Errorf("read active epoch: %w", err)
	}
	row := tx.QueryRow(ctx, "SELECT "+primaryColumns+`
		FROM accepted_heads h JOIN admissions a USING (commit_no)
		WHERE h.tenant=$1 AND h.source=$2 AND h.epoch=$3`, device.Tenant, device.Source, head.ActiveEpoch)
	event, err := readEvent(row)
	if err == nil {
		head.Event = &event
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return Head{}, fmt.Errorf("read accepted head: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return Head{}, fmt.Errorf("finish current read: %w", err)
	}
	return head, nil
}

// HeadRefs reads the physically stored current pointers, including old-epoch
// pointers that are hidden by a new registration before its first event.
func (p *Primary) HeadRefs(ctx context.Context, device identity.Device) (Reference, error) {
	row := p.pool.QueryRow(ctx, `
		SELECT a.commit_no,a.event_id FROM accepted_heads h
		JOIN admissions a USING (commit_no) WHERE h.tenant=$1 AND h.source=$2`,
		device.Tenant, device.Source)
	return scanReference(row)
}

func (t *Target) HeadRefs(ctx context.Context, device identity.Device) (Reference, error) {
	row := t.pool.QueryRow(ctx, `
		SELECT p.commit_no,p.event_id FROM projected_heads h
		JOIN projected_frames p USING (event_id) WHERE h.tenant=$1 AND h.source=$2`,
		device.Tenant, device.Source)
	return scanReference(row)
}

func scanReference(row scanner) (Reference, error) {
	var ref Reference
	err := row.Scan(&ref.Commit, &ref.EventID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Reference{}, ErrEventMissing
	}
	return ref, err
}

type HistoryRequest struct {
	Device        identity.Device
	Epoch         int64
	AfterCommit   int64
	ThroughCommit int64
	Limit         int
}

type HistoryPage struct {
	Events        []Event `json:"events"`
	ThroughCommit int64   `json:"through_commit"`
	NextAfter     *int64  `json:"next_after,omitempty"`
}

func (r HistoryRequest) validate() error {
	if err := r.Device.Validate(); err != nil {
		return err
	}
	if r.Epoch < 0 || r.AfterCommit < 0 || r.ThroughCommit < r.AfterCommit || r.Limit < 1 || r.Limit > 100 {
		return fmt.Errorf("%w: invalid history window", identity.ErrInvalid)
	}
	return nil
}

func (p *Primary) History(ctx context.Context, request HistoryRequest) (HistoryPage, error) {
	if err := request.validate(); err != nil {
		return HistoryPage{}, err
	}
	rows, err := p.pool.Query(ctx, "SELECT "+primaryColumns+`
		FROM admissions a
		WHERE a.tenant=$1 AND a.source=$2 AND ($3=0 OR a.epoch=$3)
			AND a.commit_no>$4 AND a.commit_no<=$5
		ORDER BY a.commit_no LIMIT $6`, request.Device.Tenant, request.Device.Source,
		request.Epoch, request.AfterCommit, request.ThroughCommit, request.Limit+1)
	if err != nil {
		return HistoryPage{}, fmt.Errorf("query device history: %w", err)
	}
	defer rows.Close()
	page := HistoryPage{Events: make([]Event, 0, request.Limit), ThroughCommit: request.ThroughCommit}
	for rows.Next() {
		event, err := readEvent(rows)
		if err != nil {
			return HistoryPage{}, fmt.Errorf("decode device history: %w", err)
		}
		if len(page.Events) == request.Limit {
			next := page.Events[len(page.Events)-1].Commit
			page.NextAfter = &next
			break
		}
		page.Events = append(page.Events, event)
	}
	return page, rows.Err()
}

type ReceiptStatus struct {
	Reference
	HasMatchingReceipt bool `json:"has_matching_receipt"`
}

func (t *Target) Receipt(ctx context.Context, ref Reference) (ReceiptStatus, error) {
	result := ReceiptStatus{Reference: ref}
	err := t.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM projection_receipts r
			JOIN projected_frames p ON p.event_id=r.event_id AND p.commit_no=r.commit_no
			WHERE r.commit_no=$1 AND r.event_id=$2)`, ref.Commit, ref.EventID).
		Scan(&result.HasMatchingReceipt)
	if err != nil {
		return ReceiptStatus{}, fmt.Errorf("read target receipt: %w", err)
	}
	return result, nil
}

func (t *Target) ReceiptRange(ctx context.Context, after, through int64) ([]Reference, error) {
	if after < 0 || through < after || through-after > 4096 {
		return nil, fmt.Errorf("%w: invalid receipt window", identity.ErrInvalid)
	}
	rows, err := t.pool.Query(ctx, `
		SELECT r.commit_no,r.event_id FROM projection_receipts r
		JOIN projected_frames p ON p.event_id=r.event_id AND p.commit_no=r.commit_no
		WHERE r.commit_no>$1 AND r.commit_no<=$2 ORDER BY r.commit_no`, after, through)
	if err != nil {
		return nil, fmt.Errorf("open target receipt window: %w", err)
	}
	defer rows.Close()
	return readReferences(rows)
}

func (p *Primary) References(ctx context.Context, after, through int64) ([]Reference, error) {
	if after < 0 || through < after || through-after > 4096 {
		return nil, fmt.Errorf("%w: invalid authority window", identity.ErrInvalid)
	}
	rows, err := p.pool.Query(ctx, `
		SELECT commit_no,event_id FROM admissions
		WHERE commit_no>$1 AND commit_no<=$2 ORDER BY commit_no`, after, through)
	if err != nil {
		return nil, fmt.Errorf("open authority window: %w", err)
	}
	defer rows.Close()
	return readReferences(rows)
}

// Evidence is a stored event reference together with the digest of its
// canonical sample. It lets a coverage check prove that the target stores the
// same content as the authority, not merely the same key and receipt.
type Evidence struct {
	Reference
	Digest string `json:"digest"`
}

func validWindow(after, through int64) bool {
	return after >= 0 && through >= after && through-after <= 4096
}

// EvidenceRange returns the authority's accepted events with their content
// digests for the half-open window (after, through].
func (p *Primary) EvidenceRange(ctx context.Context, after, through int64) ([]Evidence, error) {
	if !validWindow(after, through) {
		return nil, fmt.Errorf("%w: invalid authority window", identity.ErrInvalid)
	}
	rows, err := p.pool.Query(ctx, `
		SELECT commit_no,event_id,digest FROM admissions
		WHERE commit_no>$1 AND commit_no<=$2 ORDER BY commit_no`, after, through)
	if err != nil {
		return nil, fmt.Errorf("open authority evidence window: %w", err)
	}
	defer rows.Close()
	return readEvidence(rows)
}

// FrameEvidenceRange returns the target's projected frames with their content
// digests for the half-open window (after, through]. Rows whose receipt is
// missing are still returned so content can be checked independently of the
// receipt bookkeeping.
func (t *Target) FrameEvidenceRange(ctx context.Context, after, through int64) ([]Evidence, error) {
	if !validWindow(after, through) {
		return nil, fmt.Errorf("%w: invalid target window", identity.ErrInvalid)
	}
	rows, err := t.pool.Query(ctx, `
		SELECT commit_no,event_id,digest FROM projected_frames
		WHERE commit_no>$1 AND commit_no<=$2 ORDER BY commit_no`, after, through)
	if err != nil {
		return nil, fmt.Errorf("open target evidence window: %w", err)
	}
	defer rows.Close()
	return readEvidence(rows)
}

func readEvidence(rows pgx.Rows) ([]Evidence, error) {
	result := make([]Evidence, 0)
	for rows.Next() {
		var entry Evidence
		if err := rows.Scan(&entry.Commit, &entry.EventID, &entry.Digest); err != nil {
			return nil, err
		}
		result = append(result, entry)
	}
	return result, rows.Err()
}

func readReferences(rows pgx.Rows) ([]Reference, error) {
	result := make([]Reference, 0)
	for rows.Next() {
		ref, err := scanReference(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, ref)
	}
	return result, rows.Err()
}
