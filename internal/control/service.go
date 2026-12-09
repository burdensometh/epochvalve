package control

import (
	"context"
	"errors"
	"fmt"
	"math"

	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Service struct {
	pool    *pgxpool.Pool
	primary *ledger.Primary
	target  *ledger.Target
}

func New(pool *pgxpool.Pool, primary *ledger.Primary, target *ledger.Target) *Service {
	return &Service{pool: pool, primary: primary, target: target}
}

type queryRower interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func (s *Service) Current(ctx context.Context) (State, error) {
	return readState(ctx, s.pool, false)
}

func readState(ctx context.Context, db queryRower, lock bool) (State, error) {
	sql := `SELECT revision,mode,fence,updated_at FROM route_state WHERE singleton`
	if lock {
		sql += " FOR UPDATE"
	}
	var state State
	err := db.QueryRow(ctx, sql).Scan(&state.Revision, &state.Mode, &state.Fence, &state.UpdatedAt)
	if err != nil {
		return State{}, fmt.Errorf("read route state: %w", err)
	}
	return state, nil
}

func (s *Service) Request(ctx context.Context, request Request) (Change, error) {
	if err := request.Validate(); err != nil {
		return Change{}, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Change{}, fmt.Errorf("begin route request: %w", err)
	}
	defer tx.Rollback(ctx)

	state, err := readState(ctx, tx, true)
	if err != nil {
		return Change{}, err
	}
	existing, err := getChange(ctx, tx, request.ID)
	if err == nil {
		if existing.ExpectedRevision != request.ExpectedRevision || existing.Destination != request.Destination ||
			existing.Reason != request.Reason {
			return Change{}, fmt.Errorf("%w: operation id reused with different input", ErrRoutingPrecondition)
		}
		return existing, nil
	}
	if !errors.Is(err, ErrChangeMissing) {
		return Change{}, err
	}
	if state.Revision != request.ExpectedRevision || state.Mode == request.Destination {
		return Change{}, fmt.Errorf("%w: current route is %s at revision %d",
			ErrRoutingPrecondition, state.Mode, state.Revision)
	}
	var pending string
	err = tx.QueryRow(ctx, `SELECT change_id FROM route_changes WHERE state='pending'`).Scan(&pending)
	if err == nil {
		return Change{}, fmt.Errorf("%w: %s is already pending", ErrRoutingPrecondition, pending)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Change{}, fmt.Errorf("check existing route request: %w", err)
	}

	var fence int64
	err = tx.QueryRow(ctx, `SELECT last_commit FROM acceptance_clock WHERE singleton`).Scan(&fence)
	if err != nil {
		return Change{}, fmt.Errorf("freeze acceptance boundary: %w", err)
	}
	change, err := scanChange(tx.QueryRow(ctx, `
		INSERT INTO route_changes(change_id,requested_revision,source_mode,destination,fence,reason,state)
		VALUES ($1,$2,$3,$4,$5,$6,'pending') RETURNING `+changeColumns,
		request.ID, state.Revision, state.Mode, request.Destination, fence, request.Reason))
	if err != nil {
		return Change{}, fmt.Errorf("store route request: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return Change{}, fmt.Errorf("commit route request: %w", err)
	}
	return change, nil
}

func (s *Service) Approve(ctx context.Context, id string) (Change, error) {
	change, err := s.Get(ctx, id)
	if err != nil {
		return Change{}, err
	}
	if change.Status == Approved {
		return change, nil
	}
	if change.Status != Pending {
		return Change{}, fmt.Errorf("%w: request is %s", ErrRoutingPrecondition, change.Status)
	}
	if change.Destination == Target {
		result, err := s.Coverage(ctx, change.Fence)
		if err != nil {
			return Change{}, err
		}
		if !result.Complete() {
			return Change{}, &CoverageError{Result: result}
		}
		// Persist the confirmed boundary in the independent target before the
		// primary routing revision flips. The certificate is idempotent by
		// change id and lets readers serve the verified prefix if the primary
		// becomes unavailable after the cutover. The resulting revision is
		// deterministic: resolve advances state.Revision (== ExpectedRevision)
		// by one.
		if err := s.target.RecordCutoverBoundary(ctx, ledger.CutoverBoundary{
			ChangeID:       change.ID,
			RouteRevision:  change.ExpectedRevision + 1,
			Destination:    Target,
			Fence:          change.Fence,
			CheckedThrough: result.CheckedThrough,
			MatchedCommits: result.Matched,
			MissingCommits: result.Missing,
			WrongIdentity:  result.WrongIdentity,
		}); err != nil {
			return Change{}, fmt.Errorf("record confirmed cutover boundary: %w", err)
		}
	}
	// Receipt verification does not hold the primary routing lock. Accepted
	// receipts are immutable in the normal projection protocol.
	return s.resolve(ctx, id, Approved)
}

func (s *Service) Cancel(ctx context.Context, id string) (Change, error) {
	if err := ValidateID(id); err != nil {
		return Change{}, err
	}
	return s.resolve(ctx, id, Cancelled)
}

func (s *Service) resolve(ctx context.Context, id, resolution string) (Change, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Change{}, fmt.Errorf("begin route resolution: %w", err)
	}
	defer tx.Rollback(ctx)

	state, err := readState(ctx, tx, true)
	if err != nil {
		return Change{}, err
	}
	change, err := getChange(ctx, tx, id)
	if err != nil {
		return Change{}, err
	}
	if change.Status == resolution {
		return change, nil
	}
	if change.Status != Pending || change.ExpectedRevision != state.Revision {
		return Change{}, fmt.Errorf("%w: change is %s, route revision %d", ErrRoutingPrecondition,
			change.Status, state.Revision)
	}
	var revision *int64
	if resolution == Approved {
		if state.Revision == math.MaxInt64 {
			return Change{}, fmt.Errorf("%w: route has exhausted revisions", ErrRoutingPrecondition)
		}
		next := state.Revision + 1
		revision = &next
		_, err := tx.Exec(ctx, `
			UPDATE route_state SET revision=$1,mode=$2,fence=$3,updated_at=clock_timestamp()
			WHERE singleton`, next, change.Destination, change.Fence)
		if err != nil {
			return Change{}, fmt.Errorf("write route state: %w", err)
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO route_revisions(revision,mode,fence,change_id) VALUES ($1,$2,$3,$4)`,
			next, change.Destination, change.Fence, id)
		if err != nil {
			return Change{}, fmt.Errorf("append route revision: %w", err)
		}
	}
	change, err = scanChange(tx.QueryRow(ctx, `
		UPDATE route_changes SET state=$2,result_revision=$3,resolved_at=clock_timestamp()
		WHERE change_id=$1 RETURNING `+changeColumns, id, resolution, revision))
	if err != nil {
		return Change{}, fmt.Errorf("store route resolution: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return Change{}, fmt.Errorf("commit route resolution: %w", err)
	}
	return change, nil
}

func (s *Service) Coverage(ctx context.Context, through int64) (Coverage, error) {
	if through < 0 {
		return Coverage{}, fmt.Errorf("%w: negative fence", identity.ErrInvalid)
	}
	limit, err := s.primary.Watermark(ctx)
	if err != nil {
		return Coverage{}, err
	}
	if through > limit {
		return Coverage{}, fmt.Errorf("%w: fence exceeds acceptance watermark", identity.ErrInvalid)
	}
	report := Coverage{Fence: through, FirstFailures: []int64{}}
	const window int64 = 512
	for report.CheckedThrough < through {
		edge := report.CheckedThrough + min(window, through-report.CheckedThrough)
		primary, err := s.primary.References(ctx, report.CheckedThrough, edge)
		if err != nil {
			return Coverage{}, err
		}
		if int64(len(primary)) != edge-report.CheckedThrough {
			return Coverage{}, errors.New("authority contains a gap inside its committed prefix")
		}
		target, err := s.target.ReceiptRange(ctx, report.CheckedThrough, edge)
		if err != nil {
			return Coverage{}, err
		}
		compareReceipts(&report, primary, target)
		report.CheckedThrough = edge
	}
	return report, nil
}

func compareReceipts(report *Coverage, expected, actual []ledger.Reference) {
	pos := 0
	for _, ref := range expected {
		for pos < len(actual) && actual[pos].Commit < ref.Commit {
			pos++
		}
		switch {
		case pos == len(actual) || actual[pos].Commit > ref.Commit:
			report.Missing++
			report.logFailure(ref.Commit)
		case actual[pos].EventID != ref.EventID:
			report.WrongIdentity++
			report.logFailure(ref.Commit)
		default:
			report.Matched++
		}
	}
}
