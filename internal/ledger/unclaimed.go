package ledger

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"epochvalve/internal/identity"
	"github.com/jackc/pgx/v5"
)

//go:embed unclaimed.sql
var UnclaimedSchema string

const (
	UnclaimedHeld     = "held"
	UnclaimedAdmitted = "admitted"
	UnclaimedRejected = "rejected"
)

var ErrUnclaimedSequence = fmt.Errorf("%w: unclaimed batch repeats a sequence internally", identity.ErrInvalid)

// HeldAdmission reports the outcome of a frame submission that could not be
// admitted yet. Duplicate is true when the exact batch had already been held.
type HeldAdmission struct {
	Device    identity.Device `json:"device"`
	Boot      string          `json:"boot"`
	Sequence  int64           `json:"sequence"`
	BatchID   int64           `json:"batch_id"`
	Position  int             `json:"position"`
	State     string          `json:"state"`
	Digest    string          `json:"digest"`
	Duplicate bool            `json:"duplicate"`
}

type heldPrepared struct {
	frame  identity.Frame
	raw    []byte
	digest string
}

// fingerprintFrames identifies an exact batch resend. It covers the full
// identity of every frame in submission order, so two batches whose samples
// happen to match but address different devices, boots or sequences never
// collapse into one pending batch.
func fingerprintFrames(prepared []heldPrepared) string {
	h := sha256.New()
	encoder := json.NewEncoder(h)
	for _, item := range prepared {
		if err := encoder.Encode(item.frame); err != nil {
			// Encoding an in-memory Frame cannot realistically fail; guard anyway.
			panic(fmt.Errorf("fingerprint frame: %w", err))
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

// SubmissionOutcome distinguishes an admitted batch from one parked to wait
// for a boot registration.
type SubmissionOutcome struct {
	Held     bool
	Admitted []Admission
	HeldRows []HeldAdmission
}

// Submit admits a batch when every boot it names is registered, otherwise it
// parks the whole batch in the unclaimed area. A parked batch is atomic with
// one device's registration, so batches spanning multiple devices and mixed
// batches (some registered, some unknown) keep the not-found behavior of
// direct admission rather than being split.
func (p *Primary) Submit(ctx context.Context, frames []identity.Frame) (SubmissionOutcome, error) {
	admitted, err := p.AcceptBatch(ctx, frames)
	if err == nil {
		return SubmissionOutcome{Admitted: admitted}, nil
	}
	if !errors.Is(err, errAllUnclaimed) {
		return SubmissionOutcome{}, err
	}
	if spansMultipleDevices(frames) {
		return SubmissionOutcome{}, fmt.Errorf("%w: unregistered frames span multiple devices", identity.ErrBoot)
	}
	held, _, err := p.HoldUnclaimed(ctx, frames)
	if err == nil {
		return SubmissionOutcome{Held: true, HeldRows: held}, nil
	}
	if errors.Is(err, errBootNowRegistered) {
		// A concurrent registration claimed the lock first; the boots now
		// resolve, so the batch takes the ordinary admission path.
		admitted, err = p.AcceptBatch(ctx, frames)
		if err != nil {
			return SubmissionOutcome{}, err
		}
		return SubmissionOutcome{Admitted: admitted}, nil
	}
	return SubmissionOutcome{}, err
}

func spansMultipleDevices(frames []identity.Frame) bool {
	if len(frames) == 0 {
		return false
	}
	first := frames[0].Device
	for _, frame := range frames[1:] {
		if frame.Device != first {
			return true
		}
	}
	return false
}

// HoldUnclaimed stores a batch whose boot token has no registration. Resending
// the exact batch while it is still held returns the stored rows with Duplicate
// set. A batch already admitted or rejected does not match, so the caller falls
// through to normal admission instead.
func (p *Primary) HoldUnclaimed(ctx context.Context, frames []identity.Frame) ([]HeldAdmission, bool, error) {
	prepared, devices, err := prepareHeld(frames)
	if err != nil {
		return nil, false, err
	}
	fingerprint := fingerprintFrames(prepared)
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("begin unclaimed batch: %w", err)
	}
	defer tx.Rollback(ctx)

	// Frames can arrive before the device itself is registered, so reserve and
	// lock every involved device row. The lock serializes against a concurrent
	// registration, which takes the same lock in FOR UPDATE.
	for _, device := range devices {
		if _, err := tx.Exec(ctx, `
			INSERT INTO devices(tenant, source, active_epoch)
			VALUES ($1,$2,0) ON CONFLICT (tenant, source) DO NOTHING`,
			device.Tenant, device.Source); err != nil {
			return nil, false, fmt.Errorf("reserve device for unclaimed batch: %w", err)
		}
		var locked int64
		err := tx.QueryRow(ctx, `
			SELECT active_epoch FROM devices WHERE tenant=$1 AND source=$2 FOR UPDATE`,
			device.Tenant, device.Source).Scan(&locked)
		if err != nil {
			return nil, false, fmt.Errorf("lock device for unclaimed batch: %w", err)
		}
	}

	// A registration may have created the boot while this transaction waited
	// for the device lock. Recheck under the lock: if every boot now resolves,
	// abandon the park and let the caller run normal admission instead. This
	// closes the window where a frame could be stored just after the
	// registration's claim pass and be left permanently held.
	refs := make([]bootRef, 0, len(prepared))
	seenRef := make(map[bootRef]bool, len(prepared))
	for _, item := range prepared {
		ref := bootRef{item.frame.Tenant, item.frame.Source, item.frame.Boot}
		if !seenRef[ref] {
			seenRef[ref] = true
			refs = append(refs, ref)
		}
	}
	registered, err := bootsRegistered(ctx, tx, refs)
	if err != nil {
		return nil, false, err
	}
	if registered {
		return nil, false, errBootNowRegistered
	}

	// prepareHeld guarantees a single-device batch. Only a still-held batch
	// dedupes; once a batch is admitted or rejected the same frames may be
	// submitted again and take the normal admission path.
	primary := devices[0]
	var existing int64
	var existingState string
	err = tx.QueryRow(ctx, `
		SELECT batch_id,state FROM unclaimed_batches
		WHERE tenant=$1 AND source=$2 AND fingerprint=$3 AND state='held'`,
		primary.Tenant, primary.Source, fingerprint).Scan(&existing, &existingState)
	if err == nil {
		rows, queryErr := tx.Query(ctx, `
			SELECT position,tenant,source,boot,sequence,payload,digest
			FROM unclaimed_frames WHERE batch_id=$1 ORDER BY position`, existing)
		if queryErr != nil {
			return nil, false, fmt.Errorf("reread unclaimed batch: %w", queryErr)
		}
		result, scanErr := scanHeld(rows, existing, existingState, true)
		rows.Close()
		if scanErr != nil {
			return nil, false, scanErr
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, false, fmt.Errorf("commit unclaimed reread: %w", err)
		}
		return result, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, false, fmt.Errorf("lookup unclaimed batch: %w", err)
	}

	var batchID int64
	err = tx.QueryRow(ctx, `
		INSERT INTO unclaimed_batches(tenant,source,fingerprint,frame_count)
		VALUES ($1,$2,$3,$4) RETURNING batch_id`,
		primary.Tenant, primary.Source, fingerprint, len(prepared)).Scan(&batchID)
	if err != nil {
		return nil, false, fmt.Errorf("store unclaimed batch: %w", err)
	}
	for position, item := range prepared {
		_, err := tx.Exec(ctx, `
			INSERT INTO unclaimed_frames(batch_id,position,tenant,source,boot,sequence,payload,digest)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
			batchID, position, item.frame.Tenant, item.frame.Source, item.frame.Boot,
			item.frame.Sequence, item.raw, item.digest)
		if err != nil {
			return nil, false, fmt.Errorf("store unclaimed frame %d: %w", position, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, false, fmt.Errorf("commit unclaimed batch: %w", err)
	}

	result := make([]HeldAdmission, 0, len(prepared))
	for position, item := range prepared {
		result = append(result, HeldAdmission{
			Device:   item.frame.Device,
			Boot:     item.frame.Boot,
			Sequence: item.frame.Sequence,
			BatchID:  batchID,
			Position: position,
			State:    UnclaimedHeld,
			Digest:   item.digest,
		})
	}
	return result, false, nil
}

func prepareHeld(frames []identity.Frame) ([]heldPrepared, []identity.Device, error) {
	if len(frames) < 1 || len(frames) > identity.MaxBatch {
		return nil, nil, fmt.Errorf("%w: batch size out of range", identity.ErrInvalid)
	}
	prepared := make([]heldPrepared, len(frames))
	devices := make([]identity.Device, 0, len(frames))
	seenDevice := make(map[identity.Device]bool, len(frames))
	seenSequence := make(map[string]bool, len(frames))
	for i, frame := range frames {
		if err := frame.Device.Validate(); err != nil {
			return nil, nil, fmt.Errorf("frame %d: %w", i, err)
		}
		if err := identity.ValidateBoot(frame.Boot); err != nil {
			return nil, nil, fmt.Errorf("frame %d: %w", i, err)
		}
		if frame.Sequence < 0 {
			return nil, nil, fmt.Errorf("frame %d: %w: sequence must be nonnegative", i, identity.ErrInvalid)
		}
		raw, digest, err := frame.Body.Encode()
		if err != nil {
			return nil, nil, fmt.Errorf("frame %d: %w", i, err)
		}
		prepared[i] = heldPrepared{frame: frame, raw: raw, digest: digest}
		if !seenDevice[frame.Device] {
			if len(devices) > 0 {
				return nil, nil, fmt.Errorf("%w: an unclaimed batch must target one device", identity.ErrInvalid)
			}
			devices = append(devices, frame.Device)
			seenDevice[frame.Device] = true
		}
		sequenceKey := fmt.Sprintf("%s/%s/%s/%d", frame.Tenant, frame.Source, frame.Boot, frame.Sequence)
		if seenSequence[sequenceKey] {
			return nil, nil, fmt.Errorf("%w: frame %d repeats sequence %d in the same batch",
				ErrUnclaimedSequence, i, frame.Sequence)
		}
		seenSequence[sequenceKey] = true
	}
	return prepared, devices, nil
}

func scanHeld(rows pgx.Rows, batchID int64, state string, duplicate bool) ([]HeldAdmission, error) {
	result := make([]HeldAdmission, 0)
	for rows.Next() {
		var held HeldAdmission
		var raw []byte
		if err := rows.Scan(&held.Position, &held.Device.Tenant, &held.Device.Source, &held.Boot,
			&held.Sequence, &raw, &held.Digest); err != nil {
			return nil, fmt.Errorf("decode unclaimed frame: %w", err)
		}
		held.BatchID = batchID
		held.State = state
		held.Duplicate = duplicate
		result = append(result, held)
	}
	return result, rows.Err()
}

// heldFrame is one decoded frame of a pending batch, in submission order.
type heldFrame struct {
	BatchID  int64
	Position int
	Frame    identity.Frame
	Raw      []byte
	Digest   string
}

// heldBatch loads one pending batch with its frames.
func heldBatch(ctx context.Context, tx pgx.Tx, batchID int64) (UnclaimedBatch, []heldFrame, error) {
	var batch UnclaimedBatch
	var reason *string
	err := tx.QueryRow(ctx, `
		SELECT batch_id,tenant,source,fingerprint,state,frame_count,
			received_at,updated_at,admitted_epoch,reject_reason
		FROM unclaimed_batches WHERE batch_id=$1 FOR UPDATE`, batchID).
		Scan(&batch.BatchID, &batch.Device.Tenant, &batch.Device.Source, &batch.Fingerprint,
			&batch.State, &batch.FrameCount, &batch.ReceivedAt, &batch.UpdatedAt,
			&batch.AdmittedEpoch, &reason)
	if err != nil {
		return UnclaimedBatch{}, nil, fmt.Errorf("lock unclaimed batch: %w", err)
	}
	if reason != nil {
		batch.RejectReason = *reason
	}
	rows, err := tx.Query(ctx, `
		SELECT position,tenant,source,boot,sequence,payload,digest
		FROM unclaimed_frames WHERE batch_id=$1 ORDER BY position`, batchID)
	if err != nil {
		return UnclaimedBatch{}, nil, fmt.Errorf("read unclaimed frames: %w", err)
	}
	defer rows.Close()
	frames := make([]heldFrame, 0, batch.FrameCount)
	for rows.Next() {
		var item heldFrame
		item.BatchID = batchID
		if err := rows.Scan(&item.Position, &item.Frame.Tenant, &item.Frame.Source, &item.Frame.Boot,
			&item.Frame.Sequence, &item.Raw, &item.Digest); err != nil {
			return UnclaimedBatch{}, nil, fmt.Errorf("decode unclaimed frame: %w", err)
		}
		if err := json.Unmarshal(item.Raw, &item.Frame.Body); err != nil {
			return UnclaimedBatch{}, nil, fmt.Errorf("decode unclaimed sample: %w", err)
		}
		frames = append(frames, item)
	}
	return batch, frames, rows.Err()
}
