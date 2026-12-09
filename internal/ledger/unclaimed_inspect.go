package ledger

import (
	"context"
	"encoding/json"
	"fmt"

	"epochvalve/internal/identity"
)

// UnclaimedFilter selects which pending batches an inspection returns.
type UnclaimedFilter struct {
	Device identity.Device
	State  string // "", held, admitted, rejected
	After  int64  // batch_id cursor, exclusive
	Limit  int
}

// UnclaimedPage is one page of pending batches with their frames.
type UnclaimedPage struct {
	Batches   []UnclaimedBatch `json:"batches"`
	NextAfter *int64           `json:"next_after,omitempty"`
}

// UnclaimedSummary is the aggregate used by the transport status view.
type UnclaimedSummary struct {
	Held       int64  `json:"held"`
	Admitted   int64  `json:"admitted"`
	Rejected   int64  `json:"rejected"`
	OldestHeld *int64 `json:"oldest_held_batch,omitempty"`
}

func (f UnclaimedFilter) validate() error {
	if err := f.Device.Validate(); err != nil {
		return err
	}
	switch f.State {
	case "", UnclaimedHeld, UnclaimedAdmitted, UnclaimedRejected:
	default:
		return fmt.Errorf("%w: unknown unclaimed state", identity.ErrInvalid)
	}
	if f.After < 0 || f.Limit < 1 || f.Limit > 100 {
		return fmt.Errorf("%w: invalid unclaimed page", identity.ErrInvalid)
	}
	return nil
}

// Unclaimed lists pending and resolved batches for one device. When
// includeFrames is set, every returned batch carries its full frame list.
func (p *Primary) Unclaimed(ctx context.Context, filter UnclaimedFilter, includeFrames bool) (UnclaimedPage, error) {
	if err := filter.validate(); err != nil {
		return UnclaimedPage{}, err
	}
	var exists bool
	if err := p.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM devices WHERE tenant=$1 AND source=$2)`,
		filter.Device.Tenant, filter.Device.Source).Scan(&exists); err != nil {
		return UnclaimedPage{}, fmt.Errorf("check device for unclaimed page: %w", err)
	}
	if !exists {
		return UnclaimedPage{}, fmt.Errorf("%w: %s", identity.ErrDevice, filter.Device)
	}
	rows, err := p.pool.Query(ctx, `
		SELECT batch_id,tenant,source,fingerprint,state,frame_count,
			received_at,updated_at,admitted_epoch,reject_reason
		FROM unclaimed_batches
		WHERE tenant=$1 AND source=$2 AND batch_id>$3 AND ($4='' OR state=$4)
		ORDER BY batch_id LIMIT $5`,
		filter.Device.Tenant, filter.Device.Source, filter.After, filter.State, filter.Limit+1)
	if err != nil {
		return UnclaimedPage{}, fmt.Errorf("open unclaimed page: %w", err)
	}
	defer rows.Close()

	page := UnclaimedPage{Batches: make([]UnclaimedBatch, 0, filter.Limit)}
	for rows.Next() {
		var batch UnclaimedBatch
		var reason *string
		if err := rows.Scan(&batch.BatchID, &batch.Device.Tenant, &batch.Device.Source,
			&batch.Fingerprint, &batch.State, &batch.FrameCount, &batch.ReceivedAt, &batch.UpdatedAt,
			&batch.AdmittedEpoch, &reason); err != nil {
			return UnclaimedPage{}, fmt.Errorf("decode unclaimed batch: %w", err)
		}
		if reason != nil {
			batch.RejectReason = *reason
		}
		if len(page.Batches) == filter.Limit {
			next := page.Batches[len(page.Batches)-1].BatchID
			page.NextAfter = &next
			break
		}
		page.Batches = append(page.Batches, batch)
	}
	if err := rows.Err(); err != nil {
		return UnclaimedPage{}, err
	}
	if !includeFrames || len(page.Batches) == 0 {
		return page, nil
	}

	ids := make([]int64, 0, len(page.Batches))
	byBatch := make(map[int64]*UnclaimedBatch, len(page.Batches))
	for i := range page.Batches {
		ids = append(ids, page.Batches[i].BatchID)
		byBatch[page.Batches[i].BatchID] = &page.Batches[i]
	}
	frameRows, err := p.pool.Query(ctx, `
		SELECT batch_id,position,tenant,source,boot,sequence,payload,digest
		FROM unclaimed_frames
		WHERE batch_id=ANY($1::bigint[]) ORDER BY batch_id,position`, ids)
	if err != nil {
		return UnclaimedPage{}, fmt.Errorf("open unclaimed frames: %w", err)
	}
	defer frameRows.Close()
	for frameRows.Next() {
		var frame UnclaimedFrame
		var batchID int64
		var raw []byte
		if err := frameRows.Scan(&batchID, &frame.Position, &frame.Frame.Tenant, &frame.Frame.Source,
			&frame.Frame.Boot, &frame.Frame.Sequence, &raw, &frame.Digest); err != nil {
			return UnclaimedPage{}, fmt.Errorf("decode unclaimed frame: %w", err)
		}
		if err := json.Unmarshal(raw, &frame.Frame.Body); err != nil {
			return UnclaimedPage{}, fmt.Errorf("decode unclaimed sample: %w", err)
		}
		batch := byBatch[batchID]
		batch.Frames = append(batch.Frames, frame)
	}
	return page, frameRows.Err()
}

// UnclaimedTotals returns the aggregate pending-batch counts for the status view.
func (p *Primary) UnclaimedTotals(ctx context.Context) (UnclaimedSummary, error) {
	var summary UnclaimedSummary
	err := p.pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE state='held'),
			count(*) FILTER (WHERE state='admitted'),
			count(*) FILTER (WHERE state='rejected'),
			min(batch_id) FILTER (WHERE state='held')
		FROM unclaimed_batches`).
		Scan(&summary.Held, &summary.Admitted, &summary.Rejected, &summary.OldestHeld)
	if err != nil {
		return UnclaimedSummary{}, fmt.Errorf("read unclaimed totals: %w", err)
	}
	return summary, nil
}
