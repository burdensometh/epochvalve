package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"epochvalve/internal/identity"
	"github.com/jackc/pgx/v5"
)

// UnclaimedFrame is one frame of an inspected pending batch.
type UnclaimedFrame struct {
	Position int            `json:"position"`
	Frame    identity.Frame `json:"frame"`
	Digest   string         `json:"digest"`
}

// UnclaimedBatch is an inspected or stored pending batch.
type UnclaimedBatch struct {
	BatchID       int64            `json:"batch_id"`
	Device        identity.Device  `json:"device"`
	Fingerprint   string           `json:"fingerprint"`
	State         string           `json:"state"`
	FrameCount    int              `json:"frame_count"`
	ReceivedAt    time.Time        `json:"received_at"`
	UpdatedAt     time.Time        `json:"updated_at"`
	AdmittedEpoch *int64           `json:"admitted_epoch,omitempty"`
	RejectReason  string           `json:"reject_reason,omitempty"`
	Frames        []UnclaimedFrame `json:"frames,omitempty"`
}

// ClaimResolution reports what happened to one pending batch when one of its
// boot tokens became registered.
type ClaimResolution struct {
	BatchID      int64       `json:"batch_id"`
	State        string      `json:"state"`
	Admitted     []Admission `json:"admitted,omitempty"`
	RejectReason string      `json:"reject_reason,omitempty"`
}

// ClaimResult summarizes the batches resolved inside a registration.
type ClaimResult struct {
	AdmittedBatches []ClaimResolution `json:"admitted_batches"`
	RejectedBatches []ClaimResolution `json:"rejected_batches"`
}

func (r *ClaimResult) add(resolution ClaimResolution) {
	switch resolution.State {
	case UnclaimedAdmitted:
		r.AdmittedBatches = append(r.AdmittedBatches, resolution)
	case UnclaimedRejected:
		r.RejectedBatches = append(r.RejectedBatches, resolution)
	}
}

// ClaimHook adapts claimUnclaimed to the identity.Store registration hook.
func (p *Primary) ClaimHook() identity.ClaimHook {
	return func(ctx context.Context, tx pgx.Tx, device identity.Device, epoch int64,
		revision int64, clock int64) (int64, any, error) {
		result, advanced, err := claimUnclaimed(ctx, tx, device, epoch, revision, clock)
		if err != nil {
			return clock, nil, err
		}
		if len(result.AdmittedBatches) == 0 && len(result.RejectedBatches) == 0 {
			return advanced, nil, nil
		}
		return advanced, result, nil
	}
}

// resolvedFrame pairs a held frame with the epoch its boot now resolves to.
type resolvedFrame struct {
	held    heldFrame
	epoch   int64
	eventID string
}

// claimUnclaimed must run inside the registration transaction while the device
// row is locked FOR UPDATE. Held batches are considered in arrival order. A
// batch is eligible only once every boot it names is registered; it then
// either enters formal history as one atomic unit or is rejected wholesale.
// Other eligible batches keep being claimed even when one of them conflicts.
func claimUnclaimed(ctx context.Context, tx pgx.Tx, device identity.Device, registeredEpoch int64,
	revision int64, clock int64) (ClaimResult, int64, error) {
	result := ClaimResult{
		AdmittedBatches: make([]ClaimResolution, 0),
		RejectedBatches: make([]ClaimResolution, 0),
	}
	rows, err := tx.Query(ctx, `
		SELECT batch_id FROM unclaimed_batches
		WHERE tenant=$1 AND source=$2 AND state='held'
		ORDER BY batch_id FOR UPDATE`, device.Tenant, device.Source)
	if err != nil {
		return result, clock, fmt.Errorf("list held unclaimed batches: %w", err)
	}
	ids := make([]int64, 0)
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return result, clock, fmt.Errorf("decode held batch id: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return result, clock, err
	}
	rows.Close()

	// Sequences already occupied by batches admitted earlier in this same
	// claiming pass. Keyed by the resolved event identity, matching the rule
	// that two pending batches may reuse a sequence only on distinct epochs.
	reserved := make(map[string]string)

	for _, id := range ids {
		batch, frames, err := heldBatch(ctx, tx, id)
		if err != nil {
			return result, clock, err
		}
		resolved, eligible, err := resolveHeldBatch(ctx, tx, frames)
		if err != nil {
			return result, clock, err
		}
		if !eligible {
			// Still waiting on another boot this batch names; leave it held.
			continue
		}
		if reason := conflictReason(ctx, tx, resolved, reserved); reason != "" {
			if err := markRejected(ctx, tx, batch.BatchID, reason); err != nil {
				return result, clock, err
			}
			result.add(ClaimResolution{BatchID: batch.BatchID, State: UnclaimedRejected, RejectReason: reason})
			continue
		}

		resolution := ClaimResolution{
			BatchID:  batch.BatchID,
			State:    UnclaimedAdmitted,
			Admitted: make([]Admission, 0, len(resolved)),
		}
		for _, item := range resolved {
			entry, err := admitResolvedFrame(ctx, tx, item, revision, clock+1)
			if err != nil {
				return result, clock, fmt.Errorf("claim frame from batch %d: %w", batch.BatchID, err)
			}
			// Duplicate frames return their original commit; only new admits
			// extend the gap-free clock, mirroring AcceptBatch.
			if !entry.Duplicate {
				clock = entry.Commit
			}
			resolution.Admitted = append(resolution.Admitted, entry)
			reserved[item.eventID] = item.held.Digest
		}
		if err := markAdmitted(ctx, tx, batch.BatchID, registeredEpoch); err != nil {
			return result, clock, err
		}
		result.add(resolution)
	}
	return result, clock, nil
}

// resolveHeldBatch maps each held frame to its registered epoch. It returns
// eligible=false when any boot the batch names is still unregistered, in which
// case the atomic batch must keep waiting as a whole.
func resolveHeldBatch(ctx context.Context, tx pgx.Tx, frames []heldFrame) ([]resolvedFrame, bool, error) {
	resolved := make([]resolvedFrame, 0, len(frames))
	seenEvent := make(map[string]bool, len(frames))
	for _, item := range frames {
		epoch, err := identity.ResolveBoot(ctx, tx, item.Frame.Device, item.Frame.Boot)
		if errors.Is(err, identity.ErrBoot) {
			return nil, false, nil
		}
		if err != nil {
			return nil, false, fmt.Errorf("resolve held boot: %w", err)
		}
		key := identity.Key{Device: item.Frame.Device, Epoch: epoch.Number, Sequence: item.Frame.Sequence}
		entry := resolvedFrame{held: item, epoch: epoch.Number, eventID: key.EventID()}
		if seenEvent[entry.eventID] {
			// A repeated event key inside one batch cannot satisfy atomicity.
			return nil, false, fmt.Errorf("%w: batch repeats event %s", ErrUnclaimedSequence, entry.eventID)
		}
		seenEvent[entry.eventID] = true
		resolved = append(resolved, entry)
	}
	return resolved, true, nil
}

// conflictReason returns a non-empty reason when the batch cannot enter formal
// history. Batches are processed in arrival order, so conflicts are decided by
// first-come-first-served: an earlier batch already lives in admissions or the
// in-pass reserved map, and a later batch clashing with it is rejected. Two
// frames resolving to the same event key inside one batch also fail.
func conflictReason(ctx context.Context, tx pgx.Tx,
	frames []resolvedFrame, reserved map[string]string) string {
	within := make(map[string]string, len(frames))
	for _, item := range frames {
		if prior, ok := within[item.eventID]; ok {
			if prior != item.held.Digest {
				return fmt.Sprintf("event %s carries conflicting samples inside the batch", item.eventID)
			}
			return fmt.Sprintf("event %s repeats inside the batch", item.eventID)
		}
		within[item.eventID] = item.held.Digest

		var admittedDigest string
		err := tx.QueryRow(ctx, `SELECT digest FROM admissions WHERE event_id=$1`, item.eventID).Scan(&admittedDigest)
		switch {
		case err == nil:
			if admittedDigest != item.held.Digest {
				return fmt.Sprintf("event %s conflicts with accepted history", item.eventID)
			}
		case !errors.Is(err, pgx.ErrNoRows):
			return fmt.Sprintf("check accepted history for %s: %v", item.eventID, err)
		}

		if prior, ok := reserved[item.eventID]; ok && prior != item.held.Digest {
			return fmt.Sprintf("event %s conflicts with an earlier pending batch", item.eventID)
		}
	}
	return ""
}

func admitResolvedFrame(ctx context.Context, tx pgx.Tx, item resolvedFrame, revision, candidate int64) (Admission, error) {
	frame := item.held.Frame
	key := identity.Key{Device: frame.Device, Epoch: item.epoch, Sequence: frame.Sequence}
	eventID := item.eventID
	row := tx.QueryRow(ctx, "SELECT "+primaryColumns+`
		FROM admissions a WHERE a.event_id=$1`, eventID)
	existing, err := readEvent(row)
	if err == nil {
		if existing.Digest != item.held.Digest {
			return Admission{}, fmt.Errorf("%w: %s", identity.ErrConflict, eventID)
		}
		return existing.Admission(true), nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Admission{}, fmt.Errorf("lookup accepted event: %w", err)
	}

	if candidate < 1 {
		return Admission{}, errors.New("acceptance clock exhausted")
	}
	var sample identity.Sample
	if err := json.Unmarshal(item.held.Raw, &sample); err != nil {
		return Admission{}, fmt.Errorf("decode held sample: %w", err)
	}
	event := Event{
		Key:           key,
		Reference:     Reference{Commit: candidate, EventID: eventID},
		Boot:          frame.Boot,
		Body:          sample,
		Digest:        item.held.Digest,
		RouteRevision: revision,
	}
	err = tx.QueryRow(ctx, `
		INSERT INTO admissions(commit_no,event_id,tenant,source,epoch,sequence,
			boot,payload,digest,route_revision)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
		RETURNING accepted_at`, event.Commit, event.Reference.EventID, event.Tenant, event.Source, event.Epoch,
		event.Sequence, event.Boot, item.held.Raw, event.Digest, event.RouteRevision).Scan(&event.AcceptedAt)
	if err != nil {
		return Admission{}, fmt.Errorf("store authority row: %w", err)
	}
	if err := writeLegacy(ctx, tx, event); err != nil {
		return Admission{}, err
	}
	if err := writeHead(ctx, tx, event); err != nil {
		return Admission{}, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO publish_outbox(commit_no) VALUES ($1)`, event.Commit); err != nil {
		return Admission{}, fmt.Errorf("stage outbox row: %w", err)
	}
	return event.Admission(false), nil
}

func markAdmitted(ctx context.Context, tx pgx.Tx, batchID, epoch int64) error {
	_, err := tx.Exec(ctx, `
		UPDATE unclaimed_batches
		SET state='admitted',admitted_epoch=$2,updated_at=clock_timestamp()
		WHERE batch_id=$1 AND state='held'`, batchID, epoch)
	if err != nil {
		return fmt.Errorf("mark unclaimed batch admitted: %w", err)
	}
	return nil
}

func markRejected(ctx context.Context, tx pgx.Tx, batchID int64, reason string) error {
	_, err := tx.Exec(ctx, `
		UPDATE unclaimed_batches
		SET state='rejected',reject_reason=left($2,512),updated_at=clock_timestamp()
		WHERE batch_id=$1 AND state='held'`, batchID, reason)
	if err != nil {
		return fmt.Errorf("mark unclaimed batch rejected: %w", err)
	}
	return nil
}
