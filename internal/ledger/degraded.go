package ledger

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"time"

	"epochvalve/internal/identity"
	"github.com/jackc/pgx/v5"
)

//go:embed degraded.sql
var DegradedSchema string

// ErrBoundaryMissing means no target-cutover boundary certificate has ever
// been durably recorded. Degraded reads cannot invent a boundary.
var ErrBoundaryMissing = errors.New("no confirmed cutover boundary is recorded")

// CutoverBoundary is the durable certificate for the commit prefix that was
// verified complete in the target layout when traffic moved to target.
type CutoverBoundary struct {
	ChangeID       string    `json:"change_id"`
	RouteRevision  int64     `json:"route_revision"`
	Destination    string    `json:"destination"`
	Fence          int64     `json:"fence"`
	CheckedThrough int64     `json:"checked_through"`
	MatchedCommits int64     `json:"matched_commits"`
	MissingCommits int64     `json:"missing_commits"`
	WrongIdentity  int64     `json:"wrong_identity"`
	ConfirmedAt    time.Time `json:"confirmed_at"`
}

// DegradedRead is one journal row describing a boundary-scoped read served
// while the primary authority was unavailable.
type DegradedRead struct {
	ID               int64     `json:"id"`
	RecordedAt       time.Time `json:"recorded_at"`
	RequestID        string    `json:"request_id"`
	Tenant           string    `json:"tenant"`
	Source           string    `json:"source"`
	Endpoint         string    `json:"endpoint"`
	AfterCommit      int64     `json:"after_commit"`
	RequestedThrough *int64    `json:"requested_through,omitempty"`
	EffectiveThrough int64     `json:"effective_through"`
	Epoch            int64     `json:"epoch"`
	Limit            int       `json:"limit"`
	BoundaryChangeID string    `json:"boundary_change_id"`
	BoundaryRevision int64     `json:"boundary_revision"`
	BoundaryFence    int64     `json:"boundary_fence"`
	Outcome          string    `json:"outcome"`
	ReturnedCount    int       `json:"returned_count"`
	PrimaryReachable bool      `json:"primary_reachable"`
	Detail           string    `json:"detail"`
}

// DeviceProjectionStats summarises what the independent target physically
// stores for a device relative to a confirmed boundary. Rows beyond the fence
// are visible for investigation but are not confirmed by the cutover.
type DeviceProjectionStats struct {
	AtOrBeforeBoundary int64 `json:"at_or_before_boundary"`
	BeyondBoundary     int64 `json:"beyond_boundary"`
	MaxCommit          int64 `json:"max_commit"`
}

// EnsureDegradedSchema applies the additive degraded-read tables. The migration
// runner applies the same SQL under a registered migration; this keeps a
// gateway that starts against an already-initialised target self-sufficient.
func (t *Target) EnsureDegradedSchema(ctx context.Context) error {
	if _, err := t.pool.Exec(ctx, DegradedSchema); err != nil {
		return fmt.Errorf("ensure degraded read schema: %w", err)
	}
	return nil
}

// RecordCutoverBoundary durably stores the boundary confirmed by an approved
// target transition. The change id is the primary key, so retrying approval
// after a later failure records the same certificate once.
func (t *Target) RecordCutoverBoundary(ctx context.Context, boundary CutoverBoundary) error {
	if boundary.ChangeID == "" || boundary.Fence < 0 || boundary.CheckedThrough < boundary.Fence ||
		boundary.MatchedCommits < 0 || boundary.MissingCommits < 0 || boundary.WrongIdentity < 0 {
		return fmt.Errorf("%w: invalid cutover boundary certificate", identity.ErrInvalid)
	}
	_, err := t.pool.Exec(ctx, `
		INSERT INTO cutover_boundaries(
			change_id, route_revision, destination, fence, checked_through,
			matched_commits, missing_commits, wrong_identity)
		VALUES ($1,$2,'target',$3,$4,$5,$6,$7)
		ON CONFLICT (change_id) DO NOTHING`,
		boundary.ChangeID, boundary.RouteRevision, boundary.Fence, boundary.CheckedThrough,
		boundary.MatchedCommits, boundary.MissingCommits, boundary.WrongIdentity)
	if err != nil {
		return fmt.Errorf("record cutover boundary: %w", err)
	}
	return nil
}

const boundaryColumns = `change_id,route_revision,destination,fence,checked_through,
	matched_commits,missing_commits,wrong_identity,confirmed_at`

func scanBoundary(row scanner) (CutoverBoundary, error) {
	var b CutoverBoundary
	err := row.Scan(&b.ChangeID, &b.RouteRevision, &b.Destination, &b.Fence, &b.CheckedThrough,
		&b.MatchedCommits, &b.MissingCommits, &b.WrongIdentity, &b.ConfirmedAt)
	return b, err
}

// LatestCutoverBoundary returns the most recently approved target boundary.
// Route revisions are monotonic, so the highest revision identifies the
// current confirmed edge even after later rollbacks.
func (t *Target) LatestCutoverBoundary(ctx context.Context) (CutoverBoundary, error) {
	row := t.pool.QueryRow(ctx, `
		SELECT `+boundaryColumns+`
		FROM cutover_boundaries
		ORDER BY route_revision DESC, confirmed_at DESC, change_id
		LIMIT 1`)
	b, err := scanBoundary(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return CutoverBoundary{}, ErrBoundaryMissing
	}
	if err != nil {
		return CutoverBoundary{}, fmt.Errorf("read latest cutover boundary: %w", err)
	}
	return b, nil
}

// ListCutoverBoundaries pages certificates by route revision (exclusive).
func (t *Target) ListCutoverBoundaries(ctx context.Context, afterRevision int64, limit int) ([]CutoverBoundary, error) {
	if afterRevision < 0 || limit < 1 || limit > 100 {
		return nil, fmt.Errorf("%w: invalid boundary page", identity.ErrInvalid)
	}
	rows, err := t.pool.Query(ctx, `
		SELECT `+boundaryColumns+`
		FROM cutover_boundaries
		WHERE route_revision > $1
		ORDER BY route_revision ASC LIMIT $2`, afterRevision, limit+1)
	if err != nil {
		return nil, fmt.Errorf("open cutover boundary history: %w", err)
	}
	defer rows.Close()
	result := make([]CutoverBoundary, 0)
	for rows.Next() {
		b, err := scanBoundary(rows)
		if err != nil {
			return nil, fmt.Errorf("decode cutover boundary: %w", err)
		}
		result = append(result, b)
	}
	return result, rows.Err()
}

// RecordDegradedRead appends one journal entry and returns its identity.
func (t *Target) RecordDegradedRead(ctx context.Context, entry DegradedRead) (int64, error) {
	var id int64
	err := t.pool.QueryRow(ctx, `
		INSERT INTO degraded_read_journal(
			request_id, tenant, source, endpoint, after_commit, requested_through,
			effective_through, epoch, limit_n, boundary_change_id, boundary_revision,
			boundary_fence, outcome, returned_count, primary_reachable, detail)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)
		RETURNING id`,
		entry.RequestID, entry.Tenant, entry.Source, entry.Endpoint, entry.AfterCommit,
		entry.RequestedThrough, entry.EffectiveThrough, entry.Epoch, entry.Limit,
		entry.BoundaryChangeID, entry.BoundaryRevision, entry.BoundaryFence,
		entry.Outcome, entry.ReturnedCount, entry.PrimaryReachable, entry.Detail).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("record degraded read journal: %w", err)
	}
	return id, nil
}

// DegradedReadCount reports how many degraded reads have been journaled.
func (t *Target) DegradedReadCount(ctx context.Context) (int64, error) {
	var count int64
	if err := t.pool.QueryRow(ctx, `SELECT count(*) FROM degraded_read_journal`).Scan(&count); err != nil {
		return 0, fmt.Errorf("count degraded read journal: %w", err)
	}
	return count, nil
}

// ListDegradedReads pages the journal by row id (exclusive), optionally
// filtered to one device.
func (t *Target) ListDegradedReads(ctx context.Context, afterID int64, limit int, device identity.Device) ([]DegradedRead, error) {
	if afterID < 0 || limit < 1 || limit > 100 {
		return nil, fmt.Errorf("%w: invalid journal page", identity.ErrInvalid)
	}
	query := `
		SELECT id,recorded_at,request_id,tenant,source,endpoint,after_commit,requested_through,
			effective_through,epoch,limit_n,boundary_change_id,boundary_revision,boundary_fence,
			outcome,returned_count,primary_reachable,detail
		FROM degraded_read_journal
		WHERE id > $1`
	args := []any{afterID}
	if device.Tenant != "" || device.Source != "" {
		query += ` AND tenant=$2 AND source=$3`
		args = append(args, device.Tenant, device.Source)
	}
	query += ` ORDER BY id ASC LIMIT ` + fmt.Sprintf("$%d", len(args)+1)
	args = append(args, limit+1)
	rows, err := t.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("open degraded read journal: %w", err)
	}
	defer rows.Close()
	result := make([]DegradedRead, 0)
	for rows.Next() {
		var entry DegradedRead
		err := rows.Scan(&entry.ID, &entry.RecordedAt, &entry.RequestID, &entry.Tenant, &entry.Source,
			&entry.Endpoint, &entry.AfterCommit, &entry.RequestedThrough, &entry.EffectiveThrough,
			&entry.Epoch, &entry.Limit, &entry.BoundaryChangeID, &entry.BoundaryRevision,
			&entry.BoundaryFence, &entry.Outcome, &entry.ReturnedCount, &entry.PrimaryReachable,
			&entry.Detail)
		if err != nil {
			return nil, fmt.Errorf("decode degraded read journal: %w", err)
		}
		result = append(result, entry)
	}
	return result, rows.Err()
}

// History serves a device history page from the target layout using the same
// window and pagination semantics as Primary.History. Callers in degraded mode
// clamp ThroughCommit to a confirmed boundary before calling.
func (t *Target) History(ctx context.Context, request HistoryRequest) (HistoryPage, error) {
	if err := request.validate(); err != nil {
		return HistoryPage{}, err
	}
	rows, err := t.pool.Query(ctx, "SELECT "+targetColumns+`
		FROM projected_frames p
		WHERE p.tenant=$1 AND p.source=$2 AND ($3=0 OR p.epoch=$3)
			AND p.commit_no>$4 AND p.commit_no<=$5
		ORDER BY p.commit_no LIMIT $6`, request.Device.Tenant, request.Device.Source,
		request.Epoch, request.AfterCommit, request.ThroughCommit, request.Limit+1)
	if err != nil {
		return HistoryPage{}, fmt.Errorf("query target device history: %w", err)
	}
	defer rows.Close()
	page := HistoryPage{Events: make([]Event, 0, request.Limit), ThroughCommit: request.ThroughCommit}
	for rows.Next() {
		event, err := readEvent(rows)
		if err != nil {
			return HistoryPage{}, fmt.Errorf("decode target device history: %w", err)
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

// EventByKey reads one event by its stable key from the target layout.
func (t *Target) EventByKey(ctx context.Context, key identity.Key) (Event, error) {
	if err := key.Validate(); err != nil {
		return Event{}, err
	}
	row := t.pool.QueryRow(ctx, "SELECT "+targetColumns+`
		FROM projected_frames p WHERE p.event_id=$1`, key.EventID())
	event, err := readEvent(row)
	return eventResult(event, err)
}

// BoundaryHead reconstructs the device head exactly at a confirmed commit
// boundary: the greatest (epoch, sequence) projected frame with commit at or
// before the fence. This mirrors the head advancement rule used by the primary
// acceptance path and the target projection upsert.
func (t *Target) BoundaryHead(ctx context.Context, device identity.Device, fence int64) (*Event, error) {
	if err := device.Validate(); err != nil {
		return nil, err
	}
	if fence < 0 {
		return nil, fmt.Errorf("%w: negative boundary fence", identity.ErrInvalid)
	}
	row := t.pool.QueryRow(ctx, "SELECT "+targetColumns+`
		FROM projected_frames p
		WHERE p.tenant=$1 AND p.source=$2 AND p.commit_no<=$3
		ORDER BY p.epoch DESC, p.sequence DESC, p.commit_no DESC
		LIMIT 1`, device.Tenant, device.Source, fence)
	event, err := readEvent(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read boundary head: %w", err)
	}
	return &event, nil
}

// DeviceProjectionStats reports target physical coverage around a boundary.
func (t *Target) DeviceProjectionStats(ctx context.Context, device identity.Device, fence int64) (DeviceProjectionStats, error) {
	var stats DeviceProjectionStats
	err := t.pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE commit_no<=$3),
		       count(*) FILTER (WHERE commit_no>$3),
		       COALESCE(max(commit_no),0)
		FROM projected_frames
		WHERE tenant=$1 AND source=$2`, device.Tenant, device.Source, fence).
		Scan(&stats.AtOrBeforeBoundary, &stats.BeyondBoundary, &stats.MaxCommit)
	if err != nil {
		return DeviceProjectionStats{}, fmt.Errorf("read device projection stats: %w", err)
	}
	return stats, nil
}

// Ping checks the primary pool reachability for status reporting.
func (p *Primary) Ping(ctx context.Context) error {
	return p.pool.Ping(ctx)
}
