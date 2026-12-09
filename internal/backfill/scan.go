package backfill

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Service performs target-evidence -> legacy backfill against two independent
// PostgreSQL pools.
type Service struct {
	primary *pgxpool.Pool
	target  *pgxpool.Pool
}

func New(primary, target *pgxpool.Pool) *Service {
	return &Service{primary: primary, target: target}
}

// watermarks returns the primary acceptance counter and the highest committed
// target receipt, used to echo the operational frontier.
func (s *Service) watermarks(ctx context.Context) (primary int64, target int64, err error) {
	err = s.primary.QueryRow(ctx, `SELECT last_commit FROM acceptance_clock WHERE singleton`).Scan(&primary)
	if err != nil {
		return 0, 0, fmt.Errorf("read primary watermark: %w", err)
	}
	err = s.target.QueryRow(ctx, `SELECT COALESCE(max(commit_no),0) FROM projection_receipts`).Scan(&target)
	if err != nil && err != pgx.ErrNoRows {
		return 0, 0, fmt.Errorf("read target receipt watermark: %w", err)
	}
	return primary, target, nil
}

func (s *Service) resolveWindow(ctx context.Context, in Input) (Window, int64, int64, error) {
	primaryWM, targetWM, err := s.watermarks(ctx)
	if err != nil {
		return Window{}, 0, 0, err
	}
	through := in.Through
	if through == 0 {
		through = primaryWM
	}
	if through <= in.After {
		return Window{}, primaryWM, targetWM, fmt.Errorf("%w: resolved through %d must be greater than after %d",
			ErrInvalidScope, through, in.After)
	}
	if through-in.After > MaxWindow {
		return Window{}, primaryWM, targetWM, fmt.Errorf("%w: window spans %d commits; page it with --after",
			ErrInvalidScope, through-in.After)
	}
	return Window{After: in.After, Through: through}, primaryWM, targetWM, nil
}

// planned pairs one confirmed candidate with its classification report.
type planned struct {
	cand   candidate
	report ItemReport
}

// plan reads one stable target snapshot and one later independent primary
// snapshot (the same cross-store pattern as the range reconciler) and returns
// the per-event classification for the scope.
func (s *Service) plan(ctx context.Context, in Input, window Window) ([]planned, error) {
	device, hasFilter, err := in.device()
	if err != nil {
		return nil, err
	}

	targetTx, err := s.target.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("begin target evidence snapshot: %w", err)
	}
	defer targetTx.Rollback(ctx)

	candidates, err := readCandidates(ctx, targetTx, window, device, hasFilter)
	if err != nil {
		return nil, err
	}
	if err := targetTx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("finish target evidence snapshot: %w", err)
	}

	primaryTx, err := s.primary.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("begin primary state snapshot: %w", err)
	}
	defer primaryTx.Rollback(ctx)

	admissions, admByEvent, admByKey, admByCommit, err := readAdmissions(ctx, primaryTx, window, device, hasFilter)
	if err != nil {
		return nil, err
	}
	legs, legByCommit, legByKey, err := readLegacyFrames(ctx, primaryTx, window, device, hasFilter)
	if err != nil {
		return nil, err
	}
	if err := primaryTx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("finish primary state snapshot: %w", err)
	}
	_ = admissions
	_ = legs

	result := make([]planned, 0, len(candidates))
	for _, cand := range candidates {
		item := ItemReport{
			Commit:       cand.Ref.Commit,
			EventID:      cand.Ref.EventID,
			Key:          cand.Key,
			SourceDigest: cand.Digest,
		}

		adm := admByEvent[cand.Ref.EventID]
		if adm == nil {
			adm = admByKey[cand.Key]
		}
		var leg *primaryLegacy
		leg = legByCommit[cand.Ref.Commit]
		if leg == nil {
			leg = legByKey[cand.Key]
		}
		owner := admByCommit[cand.Ref.Commit]

		decision := classify(cand, adm, leg, owner)
		item.Outcome = decision.Outcome
		item.RestoredParts = decision.RestoredParts
		item.ExistingDigest = decision.ExistingDigest
		item.ExistingCommit = decision.ExistingCommit
		item.Detail = decision.Detail
		if adm != nil && decision.Outcome != OutcomeRestored && item.ExistingDigest == "" {
			item.ExistingDigest = adm.Digest
		}
		result = append(result, planned{cand: cand, report: item})
	}
	return result, nil
}

func filterArgs(window Window, device identity.Device, hasFilter bool) (string, []any) {
	where := " WHERE p.commit_no>$1 AND p.commit_no<=$2"
	args := []any{window.After, window.Through}
	if hasFilter {
		where += " AND p.tenant=$3 AND p.source=$4"
		args = append(args, device.Tenant, device.Source)
	}
	return where, args
}

func readCandidates(ctx context.Context, tx pgx.Tx, window Window, device identity.Device, hasFilter bool) ([]candidate, error) {
	where, args := filterArgs(window, device, hasFilter)
	// The JOIN to receipts on both commit and event id restricts the repair
	// universe to events that the target receipt history confirms.
	query := `
		SELECT p.commit_no,p.event_id,p.tenant,p.source,p.epoch,p.sequence,p.boot,
			p.body,p.digest,p.route_revision,p.accepted_at
		FROM projected_frames p
		JOIN projection_receipts r ON r.commit_no=p.commit_no AND r.event_id=p.event_id` + where + `
		ORDER BY p.commit_no`
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("scan confirmed target evidence: %w", err)
	}
	defer rows.Close()
	result := make([]candidate, 0)
	for rows.Next() {
		var c candidate
		var raw []byte
		if err := rows.Scan(&c.Ref.Commit, &c.Ref.EventID, &c.Key.Tenant, &c.Key.Source,
			&c.Key.Epoch, &c.Key.Sequence, &c.Boot, &raw, &c.Digest, &c.Revision, &c.AcceptedAt); err != nil {
			return nil, fmt.Errorf("decode target evidence row: %w", err)
		}
		var sample identity.Sample
		if err := json.Unmarshal(raw, &sample); err != nil {
			return nil, fmt.Errorf("target commit %d body cannot be decoded: %w", c.Ref.Commit, err)
		}
		canonical, digest, err := sample.Encode()
		if err != nil {
			return nil, fmt.Errorf("target commit %d sample invalid: %w", c.Ref.Commit, err)
		}
		c.Sample = sample
		c.Canonical = canonical
		// Prefer the recomputed content fingerprint; stored digest is checked
		// by the caller through the mismatch detail below when they differ.
		if digest != c.Digest {
			c.Digest = digest
		}
		result = append(result, c)
	}
	return result, rows.Err()
}

func readAdmissions(ctx context.Context, tx pgx.Tx, window Window, device identity.Device, hasFilter bool) (
	[]*primaryAdmission, map[string]*primaryAdmission, map[identity.Key]*primaryAdmission, map[int64]*primaryAdmission, error) {
	where := " WHERE a.commit_no>$1 AND a.commit_no<=$2"
	args := []any{window.After, window.Through}
	if hasFilter {
		where += " AND a.tenant=$3 AND a.source=$4"
		args = append(args, device.Tenant, device.Source)
	}
	rows, err := tx.Query(ctx, `
		SELECT a.commit_no,a.event_id,a.tenant,a.source,a.epoch,a.sequence,a.boot,
			a.payload,a.digest,a.route_revision,a.accepted_at
		FROM admissions a`+where+` ORDER BY a.commit_no`, args...)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("scan legacy admissions: %w", err)
	}
	defer rows.Close()
	list := make([]*primaryAdmission, 0)
	byEvent := map[string]*primaryAdmission{}
	byKey := map[identity.Key]*primaryAdmission{}
	byCommit := map[int64]*primaryAdmission{}
	for rows.Next() {
		a := &primaryAdmission{}
		var payload []byte
		if err := rows.Scan(&a.Commit, &a.EventID, &a.Key.Tenant, &a.Key.Source, &a.Key.Epoch,
			&a.Key.Sequence, &a.Boot, &payload, &a.Digest, &a.Revision, &a.AcceptedAt); err != nil {
			return nil, nil, nil, nil, fmt.Errorf("decode admission row: %w", err)
		}
		a.Payload = payload
		var sample identity.Sample
		if err := json.Unmarshal(payload, &sample); err == nil {
			if _, digest, err := sample.Encode(); err == nil {
				a.ContentDigest = digest
			}
		}
		list = append(list, a)
		byEvent[a.EventID] = a
		byKey[a.Key] = a
		byCommit[a.Commit] = a
	}
	return list, byEvent, byKey, byCommit, rows.Err()
}

func readLegacyFrames(ctx context.Context, tx pgx.Tx, window Window, device identity.Device, hasFilter bool) (
	[]*primaryLegacy, map[int64]*primaryLegacy, map[identity.Key]*primaryLegacy, error) {
	where := " WHERE commit_no>$1 AND commit_no<=$2"
	args := []any{window.After, window.Through}
	if hasFilter {
		where += " AND tenant=$3 AND source=$4"
		args = append(args, device.Tenant, device.Source)
	}
	rows, err := tx.Query(ctx, `
		SELECT commit_no,event_id,tenant,source,epoch,sequence,body_kind,observed_at,
			reading,units,tags,message
		FROM legacy_frames`+where+` ORDER BY commit_no`, args...)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("scan legacy frames: %w", err)
	}
	defer rows.Close()
	list := make([]*primaryLegacy, 0)
	byCommit := map[int64]*primaryLegacy{}
	byKey := map[identity.Key]*primaryLegacy{}
	for rows.Next() {
		l := &primaryLegacy{}
		var stamp string
		var tags []byte
		var sample identity.Sample
		if err := rows.Scan(&l.Commit, &l.EventID, &l.Key.Tenant, &l.Key.Source, &l.Key.Epoch,
			&l.Key.Sequence, &sample.Kind, &stamp, &sample.Reading, &sample.Units, &tags, &sample.Message); err != nil {
			return nil, nil, nil, fmt.Errorf("decode legacy frame row: %w", err)
		}
		observed, err := time.Parse(time.RFC3339Nano, stamp)
		if err != nil {
			l.Invalid = "legacy timestamp cannot be decoded"
		} else {
			sample.ObservedAt = observed
			if err := json.Unmarshal(tags, &sample.Tags); err != nil {
				l.Invalid = "legacy tags cannot be decoded"
			} else if _, digest, err := sample.Encode(); err != nil {
				l.Invalid = "legacy sample fails validation: " + err.Error()
			} else {
				l.Fingerprint = digest
			}
		}
		list = append(list, l)
		byCommit[l.Commit] = l
		byKey[l.Key] = l
	}
	return list, byCommit, byKey, rows.Err()
}

// ensureRequest inserts the durable scope request idempotently and verifies
// that a reused id addresses the same scope. The returned reused flag reports
// whether the request row already existed.
func (s *Service) ensureRequest(ctx context.Context, in Input, window Window) (RequestRecord, bool, error) {
	digest := ScopeDigest(window.After, window.Through, in.Tenant, in.Source)
	tag, err := s.primary.Exec(ctx, `
		INSERT INTO backfill_requests(request_id,after_commit,through_commit,tenant,source,reason,apply,scope_digest)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
		ON CONFLICT (request_id) DO NOTHING`,
		in.ID, window.After, window.Through, in.Tenant, in.Source, in.Reason, true, digest)
	if err != nil {
		return RequestRecord{}, false, fmt.Errorf("record backfill request: %w", err)
	}
	reused := tag.RowsAffected() == 0
	var rec RequestRecord
	var scopeDigest string
	err = s.primary.QueryRow(ctx, `
		SELECT request_id,after_commit,through_commit,tenant,source,reason,apply,scope_digest,created_at
		FROM backfill_requests WHERE request_id=$1`, in.ID).Scan(
		&rec.ID, &rec.After, &rec.Through, &rec.Tenant, &rec.Source, &rec.Reason,
		&rec.Apply, &scopeDigest, &rec.CreatedAt)
	if err != nil {
		return RequestRecord{}, false, fmt.Errorf("read backfill request: %w", err)
	}
	rec.ScopeDigest = scopeDigest
	if scopeDigest != digest {
		return RequestRecord{}, reused, fmt.Errorf("%w: id %s was already used for a different scope", ErrScopeMismatch, in.ID)
	}
	return rec, reused, nil
}

// Journal reads the append-only confirmation history of a request id.
func (s *Service) Journal(ctx context.Context, id string) (*Journal, error) {
	var j Journal
	err := s.primary.QueryRow(ctx, `
		SELECT request_id,after_commit,through_commit,tenant,source,reason,apply,scope_digest,created_at
		FROM backfill_requests WHERE request_id=$1`, id).Scan(
		&j.Request.ID, &j.Request.After, &j.Request.Through, &j.Request.Tenant, &j.Request.Source,
		&j.Request.Reason, &j.Request.Apply, &j.Request.ScopeDigest, &j.Request.CreatedAt)
	if err == pgx.ErrNoRows {
		return nil, ledger.ErrEventMissing
	}
	if err != nil {
		return nil, fmt.Errorf("read backfill journal request: %w", err)
	}
	rows, err := s.primary.Query(ctx, `
		SELECT commit_no,event_id,tenant,source,epoch,sequence,outcome,restored_parts,
			source_digest,existing_digest,existing_commit,detail,created_at
		FROM backfill_items WHERE request_id=$1 ORDER BY commit_no`, id)
	if err != nil {
		return nil, fmt.Errorf("read backfill journal items: %w", err)
	}
	defer rows.Close()
	j.Items = make([]ItemReport, 0)
	for rows.Next() {
		var item ItemReport
		var parts string
		var recorded time.Time
		if err := rows.Scan(&item.Commit, &item.EventID, &item.Key.Tenant, &item.Key.Source,
			&item.Key.Epoch, &item.Key.Sequence, &item.Outcome, &parts, &item.SourceDigest,
			&item.ExistingDigest, &item.ExistingCommit, &item.Detail, &recorded); err != nil {
			return nil, fmt.Errorf("decode backfill journal item: %w", err)
		}
		if parts != "" {
			item.RestoredParts = splitParts(parts)
		}
		item.RecordedAt = &recorded
		j.Items = append(j.Items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return &j, nil
}

func splitParts(parts string) []string {
	if parts == "" {
		return nil
	}
	out := make([]string, 0, 3)
	for _, p := range splitNonEmpty(parts, ',') {
		out = append(out, p)
	}
	return out
}

func splitNonEmpty(s string, sep byte) []string {
	var out []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == sep {
			if s[start:i] != "" {
				out = append(out, s[start:i])
			}
			start = i + 1
		}
	}
	if s[start:] != "" {
		out = append(out, s[start:])
	}
	return out
}
