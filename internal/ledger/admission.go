package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"epochvalve/internal/identity"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Primary struct {
	pool *pgxpool.Pool
}

func NewPrimary(pool *pgxpool.Pool) *Primary {
	return &Primary{pool: pool}
}

// errAllUnclaimed signals that every frame in a batch names an unregistered
// boot token and therefore must be parked rather than admitted.
var errAllUnclaimed = errors.New("all frames await boot registration")

// errBootNowRegistered signals that, while waiting on the device lock, a
// concurrent registration created the boot, so the batch must take the normal
// admission path instead of being parked.
var errBootNowRegistered = errors.New("boot became registered during hold")

// bootRef identifies one (tenant, source, boot) triple.
type bootRef struct {
	tenant, source, boot string
}

// bootsRegistered reports whether every supplied boot now has an epoch. It
// must run while the relevant device rows are locked.
func bootsRegistered(ctx context.Context, tx pgx.Tx, refs []bootRef) (bool, error) {
	for _, ref := range refs {
		var exists bool
		err := tx.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM device_epochs WHERE tenant=$1 AND source=$2 AND boot=$3)`,
			ref.tenant, ref.source, ref.boot).Scan(&exists)
		if err != nil {
			return false, fmt.Errorf("recheck boot registration: %w", err)
		}
		if !exists {
			return false, nil
		}
	}
	return true, nil
}

// allBootsUnknown reports whether every distinct (device, boot) pair is absent
// from device_epochs. A single registered boot means the batch follows the
// normal admission path, where an unknown boot still returns not-found.
func (p *Primary) allBootsUnknown(ctx context.Context, prepared []preparedFrame) (bool, error) {
	seen := make(map[bootRef]bool, len(prepared))
	refs := make([]bootRef, 0, len(prepared))
	for _, item := range prepared {
		ref := bootRef{item.frame.Tenant, item.frame.Source, item.frame.Boot}
		if !seen[ref] {
			seen[ref] = true
			refs = append(refs, ref)
		}
	}
	for _, ref := range refs {
		var exists bool
		err := p.pool.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM device_epochs WHERE tenant=$1 AND source=$2 AND boot=$3)`,
			ref.tenant, ref.source, ref.boot).Scan(&exists)
		if err != nil {
			return false, fmt.Errorf("check boot registration: %w", err)
		}
		if exists {
			return false, nil
		}
	}
	return true, nil
}

type preparedFrame struct {
	frame  identity.Frame
	raw    []byte
	digest string
}

func prepareFrames(frames []identity.Frame) ([]preparedFrame, []identity.Device, error) {
	if len(frames) < 1 || len(frames) > identity.MaxBatch {
		return nil, nil, fmt.Errorf("%w: batch size out of range", identity.ErrInvalid)
	}
	prepared := make([]preparedFrame, len(frames))
	devices := make([]identity.Device, 0, len(frames))
	seen := make(map[identity.Device]bool, len(frames))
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
		prepared[i] = preparedFrame{frame: frame, raw: raw, digest: digest}
		if !seen[frame.Device] {
			devices = append(devices, frame.Device)
			seen[frame.Device] = true
		}
	}
	slices.SortFunc(devices, identity.CompareDevices)
	return prepared, devices, nil
}

func (p *Primary) Accept(ctx context.Context, frame identity.Frame) (Admission, error) {
	batch, err := p.AcceptBatch(ctx, []identity.Frame{frame})
	if err != nil {
		return Admission{}, err
	}
	return batch[0], nil
}

func (p *Primary) AcceptBatch(ctx context.Context, frames []identity.Frame) ([]Admission, error) {
	prepared, devices, err := prepareFrames(frames)
	if err != nil {
		return nil, err
	}
	// A batch whose boot tokens are all unregistered is parked until the boot
	// is claimed. Batches mixing registered and unknown boots keep the
	// original not-found semantics so callers cannot split an atomic unit.
	if unknown, err := p.allBootsUnknown(ctx, prepared); err != nil {
		return nil, err
	} else if unknown {
		return nil, errAllUnclaimed
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin acceptance batch: %w", err)
	}
	defer tx.Rollback(ctx)

	var revision int64
	if err := tx.QueryRow(ctx, `
		SELECT revision FROM route_state WHERE singleton FOR SHARE`).Scan(&revision); err != nil {
		return nil, fmt.Errorf("pin route revision: %w", err)
	}
	for _, device := range devices {
		if _, err := identity.LockForAdmission(ctx, tx, device); err != nil {
			return nil, err
		}
	}

	// Hold the clock through commit, so a published prefix contains no holes.
	var commit int64
	if err := tx.QueryRow(ctx, `
		SELECT last_commit FROM acceptance_clock WHERE singleton FOR UPDATE`).Scan(&commit); err != nil {
		return nil, fmt.Errorf("reserve acceptance sequence: %w", err)
	}
	initial := commit
	result := make([]Admission, 0, len(prepared))
	for i, item := range prepared {
		entry, err := acceptOne(ctx, tx, item, revision, commit+1)
		if err != nil {
			return nil, fmt.Errorf("frame %d: %w", i, err)
		}
		if !entry.Duplicate {
			commit = entry.Commit
		}
		result = append(result, entry)
	}

	if commit != initial {
		_, err := tx.Exec(ctx, `UPDATE acceptance_clock SET last_commit=$1 WHERE singleton`, commit)
		if err != nil {
			return nil, fmt.Errorf("advance acceptance sequence: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit acceptance and outbox: %w", err)
	}
	return result, nil
}

func acceptOne(ctx context.Context, tx pgx.Tx, item preparedFrame, revision, candidate int64) (Admission, error) {
	frame := item.frame
	epoch, err := identity.ResolveBoot(ctx, tx, frame.Device, frame.Boot)
	if err != nil {
		return Admission{}, err
	}
	key := identity.Key{Device: frame.Device, Epoch: epoch.Number, Sequence: frame.Sequence}
	eventID := key.EventID()
	row := tx.QueryRow(ctx, "SELECT "+primaryColumns+`
		FROM admissions a WHERE a.event_id=$1`, eventID)
	event, err := readEvent(row)
	if err == nil {
		if event.Digest != item.digest {
			return Admission{}, fmt.Errorf("%w: %s", identity.ErrConflict, eventID)
		}
		return event.Admission(true), nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Admission{}, fmt.Errorf("lookup accepted event: %w", err)
	}

	if candidate < 1 {
		return Admission{}, errors.New("acceptance clock exhausted")
	}
	event = Event{
		Key:           key,
		Reference:     Reference{Commit: candidate, EventID: eventID},
		Boot:          frame.Boot,
		Body:          frame.Body,
		Digest:        item.digest,
		RouteRevision: revision,
	}
	err = tx.QueryRow(ctx, `
		INSERT INTO admissions(commit_no,event_id,tenant,source,epoch,sequence,
			boot,payload,digest,route_revision)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
		RETURNING accepted_at`, event.Commit, event.Reference.EventID, event.Tenant, event.Source, event.Epoch,
		event.Sequence, event.Boot, item.raw, event.Digest, event.RouteRevision).Scan(&event.AcceptedAt)
	if err != nil {
		return Admission{}, fmt.Errorf("store authority row: %w", err)
	}

	if err := writeLegacy(ctx, tx, event); err != nil {
		return Admission{}, err
	}
	if err := writeHead(ctx, tx, event); err != nil {
		return Admission{}, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO publish_outbox(commit_no) VALUES ($1)`, event.Commit)
	if err != nil {
		return Admission{}, fmt.Errorf("stage outbox row: %w", err)
	}
	return event.Admission(false), nil
}

func writeLegacy(ctx context.Context, tx pgx.Tx, event Event) error {
	sample := event.Body.Normalized()
	tags, err := json.Marshal(sample.Tags)
	if err != nil {
		return fmt.Errorf("encode legacy tags: %w", err)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO legacy_frames(tenant,source,epoch,sequence,commit_no,event_id,
			body_kind,observed_at,reading,units,tags,message)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
		event.Tenant, event.Source, event.Epoch, event.Sequence, event.Commit, event.Reference.EventID,
		sample.Kind, sample.ObservedAt.Format(time.RFC3339Nano), sample.Reading, sample.Units,
		tags, sample.Message)
	if err != nil {
		return fmt.Errorf("write legacy frame: %w", err)
	}
	return nil
}

func writeHead(ctx context.Context, tx pgx.Tx, event Event) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO accepted_heads(tenant,source,epoch,sequence,commit_no)
		VALUES ($1,$2,$3,$4,$5)
		ON CONFLICT (tenant,source) DO UPDATE
		SET epoch=excluded.epoch,sequence=excluded.sequence,commit_no=excluded.commit_no
		WHERE (excluded.epoch,excluded.sequence) >
			(accepted_heads.epoch,accepted_heads.sequence)`,
		event.Tenant, event.Source, event.Epoch, event.Sequence, event.Commit)
	if err != nil {
		return fmt.Errorf("advance admitted device head: %w", err)
	}
	return nil
}
