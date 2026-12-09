package identity

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	pool *pgxpool.Pool
	hook ClaimHook
}

// ClaimHook runs inside the registration transaction after a new epoch is
// committed to device_epochs but before the transaction commits. The device row
// is already locked FOR UPDATE, so pending batches cannot move concurrently.
// It receives the resolved route revision alongside the new epoch number and
// returns the advanced acceptance clock plus an opaque claim summary (a
// ledger.ClaimResult, or nil). A nil hook is a no-op.
type ClaimHook func(ctx context.Context, tx pgx.Tx, device Device, epoch int64,
	revision int64, clock int64) (advancedClock int64, summary any, err error)

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// WithClaimHook returns a store that invokes hook whenever a registration
// creates a new epoch. The hook shares the registration transaction.
func (s *Store) WithClaimHook(hook ClaimHook) *Store {
	copy := *s
	copy.hook = hook
	return &copy
}

func (s *Store) Register(ctx context.Context, claim Claim) (Registration, error) {
	if err := claim.Validate(); err != nil {
		return Registration{}, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Registration{}, fmt.Errorf("start registration: %w", err)
	}
	defer tx.Rollback(ctx)

	result, err := register(ctx, tx, claim, s.hook)
	if err != nil {
		return Registration{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Registration{}, fmt.Errorf("commit registration: %w", err)
	}
	return result, nil
}

func register(ctx context.Context, tx pgx.Tx, claim Claim, hook ClaimHook) (Registration, error) {
	_, err := tx.Exec(ctx, `
		INSERT INTO devices(tenant, source, active_epoch)
		VALUES ($1,$2,0) ON CONFLICT (tenant, source) DO NOTHING`,
		claim.Tenant, claim.Source)
	if err != nil {
		return Registration{}, fmt.Errorf("reserve device: %w", err)
	}

	var active int64
	err = tx.QueryRow(ctx, `
		SELECT active_epoch FROM devices
		WHERE tenant=$1 AND source=$2 FOR UPDATE`, claim.Tenant, claim.Source).Scan(&active)
	if err != nil {
		return Registration{}, fmt.Errorf("lock device: %w", err)
	}

	existing, err := lookupBoot(ctx, tx, claim.Device, claim.Boot)
	if err == nil {
		if existing.Previous != claim.Previous || existing.Agent != claim.Agent {
			return Registration{}, fmt.Errorf("%w: boot token belongs to a different registration", ErrPrecondition)
		}
		return Registration{Epoch: existing, ActiveEpoch: active}, nil
	}
	if !errors.Is(err, ErrBoot) {
		return Registration{}, err
	}
	if active != claim.Previous {
		return Registration{}, fmt.Errorf("%w: expected active epoch %d, found %d",
			ErrPrecondition, claim.Previous, active)
	}
	if active == math.MaxInt64 {
		return Registration{}, fmt.Errorf("%w: device has exhausted epoch numbers", ErrPrecondition)
	}

	if active != 0 {
		tag, err := tx.Exec(ctx, `
			UPDATE device_epochs SET retired_at=clock_timestamp()
			WHERE tenant=$1 AND source=$2 AND epoch=$3 AND retired_at IS NULL`,
			claim.Tenant, claim.Source, active)
		if err != nil {
			return Registration{}, fmt.Errorf("retire previous epoch: %w", err)
		}
		if tag.RowsAffected() != 1 {
			return Registration{}, errors.New("active epoch has no open registration")
		}
	}

	next := Epoch{
		Device:   claim.Device,
		Boot:     claim.Boot,
		Number:   active + 1,
		Previous: active,
		Agent:    claim.Agent,
	}
	err = tx.QueryRow(ctx, `
		INSERT INTO device_epochs(tenant,source,epoch,boot,previous_epoch,agent)
		VALUES ($1,$2,$3,$4,$5,$6) RETURNING registered_at`,
		next.Tenant, next.Source, next.Number, next.Boot, next.Previous, next.Agent).Scan(&next.RegisteredAt)
	if err != nil {
		return Registration{}, fmt.Errorf("insert new epoch: %w", err)
	}
	_, err = tx.Exec(ctx, `
		UPDATE devices SET active_epoch=$3, updated_at=clock_timestamp()
		WHERE tenant=$1 AND source=$2`, next.Tenant, next.Source, next.Number)
	if err != nil {
		return Registration{}, fmt.Errorf("publish active epoch: %w", err)
	}
	if hook != nil {
		var revision int64
		if err := tx.QueryRow(ctx, `
			SELECT revision FROM route_state WHERE singleton FOR SHARE`).Scan(&revision); err != nil {
			return Registration{}, fmt.Errorf("pin route revision for claim: %w", err)
		}
		var clock int64
		if err := tx.QueryRow(ctx, `
			SELECT last_commit FROM acceptance_clock WHERE singleton FOR UPDATE`).Scan(&clock); err != nil {
			return Registration{}, fmt.Errorf("reserve claim clock: %w", err)
		}
		advanced, summary, err := hook(ctx, tx, claim.Device, next.Number, revision, clock)
		if err != nil {
			return Registration{}, err
		}
		if advanced != clock {
			if _, err := tx.Exec(ctx, `
				UPDATE acceptance_clock SET last_commit=$1 WHERE singleton`, advanced); err != nil {
				return Registration{}, fmt.Errorf("advance claim clock: %w", err)
			}
		}
		registration := Registration{Epoch: next, ActiveEpoch: next.Number, Created: true}
		if summary != nil {
			registration.Claims = summary
		}
		return registration, nil
	}
	return Registration{Epoch: next, ActiveEpoch: next.Number, Created: true}, nil
}

type queryRower interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func lookupBoot(ctx context.Context, db queryRower, device Device, token string) (Epoch, error) {
	var epoch Epoch
	epoch.Device = device
	epoch.Boot = token
	err := db.QueryRow(ctx, `
		SELECT epoch, previous_epoch, agent, registered_at, retired_at
		FROM device_epochs WHERE tenant=$1 AND source=$2 AND boot=$3`,
		device.Tenant, device.Source, token).Scan(&epoch.Number, &epoch.Previous, &epoch.Agent,
		&epoch.RegisteredAt, &epoch.RetiredAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Epoch{}, fmt.Errorf("%w: %s", ErrBoot, device)
	}
	if err != nil {
		return Epoch{}, fmt.Errorf("lookup boot: %w", err)
	}
	return epoch, nil
}

func (s *Store) LookupBoot(ctx context.Context, device Device, token string) (Epoch, error) {
	if err := device.Validate(); err != nil {
		return Epoch{}, err
	}
	if err := ValidateBoot(token); err != nil {
		return Epoch{}, err
	}
	return lookupBoot(ctx, s.pool, device, token)
}

func (s *Store) State(ctx context.Context, device Device) (State, error) {
	if err := device.Validate(); err != nil {
		return State{}, err
	}
	return state(ctx, s.pool, device, false)
}

// LockForAdmission pins epoch assignment until the write transaction commits.
func LockForAdmission(ctx context.Context, tx pgx.Tx, device Device) (State, error) {
	return state(ctx, tx, device, true)
}

func ResolveBoot(ctx context.Context, tx pgx.Tx, device Device, token string) (Epoch, error) {
	return lookupBoot(ctx, tx, device, token)
}

func state(ctx context.Context, db queryRower, device Device, forShare bool) (State, error) {
	query := `SELECT active_epoch,updated_at FROM devices WHERE tenant=$1 AND source=$2`
	if forShare {
		query += " FOR SHARE"
	}
	result := State{Device: device}
	err := db.QueryRow(ctx, query, device.Tenant, device.Source).Scan(&result.ActiveEpoch, &result.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return State{}, fmt.Errorf("%w: %s", ErrDevice, device)
	}
	if err != nil {
		return State{}, fmt.Errorf("read device state: %w", err)
	}
	return result, nil
}

type EpochPage struct {
	Epochs    []Epoch `json:"epochs"`
	NextAfter *int64  `json:"next_after,omitempty"`
}

func (s *Store) History(ctx context.Context, device Device, after int64, limit int) (EpochPage, error) {
	if err := device.Validate(); err != nil {
		return EpochPage{}, err
	}
	if after < 0 || limit < 1 || limit > 100 {
		return EpochPage{}, fmt.Errorf("%w: invalid epoch page", ErrInvalid)
	}
	if _, err := s.State(ctx, device); err != nil {
		return EpochPage{}, err
	}
	rows, err := s.pool.Query(ctx, `
		SELECT boot,epoch,previous_epoch,agent,registered_at,retired_at
		FROM device_epochs WHERE tenant=$1 AND source=$2 AND epoch>$3
		ORDER BY epoch LIMIT $4`, device.Tenant, device.Source, after, limit+1)
	if err != nil {
		return EpochPage{}, fmt.Errorf("open epoch history: %w", err)
	}
	defer rows.Close()
	page := EpochPage{Epochs: make([]Epoch, 0, limit)}
	for rows.Next() {
		record := Epoch{Device: device}
		if err := rows.Scan(&record.Boot, &record.Number, &record.Previous, &record.Agent,
			&record.RegisteredAt, &record.RetiredAt); err != nil {
			return EpochPage{}, fmt.Errorf("decode epoch history: %w", err)
		}
		if len(page.Epochs) == limit {
			next := page.Epochs[len(page.Epochs)-1].Number
			page.NextAfter = &next
			break
		}
		page.Epochs = append(page.Epochs, record)
	}
	return page, rows.Err()
}
