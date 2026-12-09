package backfill

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"epochvalve/internal/identity"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var errRace = errors.New("concurrent repair race, re-evaluate")

// Run plans the scope and, when Apply is true, restores missing legacy facts
// and records the append-only confirmation journal.
func (s *Service) Run(ctx context.Context, in Input) (Report, error) {
	if err := in.Validate(); err != nil {
		return Report{}, err
	}
	window, primaryWM, targetWM, err := s.resolveWindow(ctx, in)
	if err != nil {
		return Report{}, err
	}
	if in.ID == "" {
		in.ID = DefaultID(window.After, window.Through, in.Tenant, in.Source)
	}

	planned, err := s.plan(ctx, in, window)
	if err != nil {
		return Report{}, err
	}
	planItems := make([]ItemReport, 0, len(planned))
	for _, p := range planned {
		planItems = append(planItems, p.report)
	}
	request := RequestRecord{
		ID:          in.ID,
		After:       window.After,
		Through:     window.Through,
		Tenant:      in.Tenant,
		Source:      in.Source,
		Reason:      in.Reason,
		Apply:       in.Apply,
		ScopeDigest: ScopeDigest(window.After, window.Through, in.Tenant, in.Source),
	}
	report := Report{
		Request:          request,
		Apply:            in.Apply,
		Window:           window,
		PrimaryWatermark: primaryWM,
		TargetWatermark:  targetWM,
		Candidates:       len(planned),
		Counts:           countOutcomes(planItems),
		Items:            planItems,
		Conflicts:        conflictItems(planItems),
	}

	if !in.Apply {
		return report, nil
	}

	// Serialize repairs of the same scope across processes. This advisory lock
	// is never taken by the collector admission path, so live writes continue
	// concurrently while the repair runs.
	lockConn, err := s.primary.Acquire(ctx)
	if err != nil {
		return Report{}, fmt.Errorf("acquire repair connection: %w", err)
	}
	defer lockConn.Release()
	lockKey := scopeLockKey(window.After, window.Through, in.Tenant, in.Source)
	if _, err := lockConn.Exec(ctx, `SELECT pg_advisory_lock($1)`, lockKey); err != nil {
		return Report{}, fmt.Errorf("acquire scope lock: %w", err)
	}
	defer func() {
		_, _ = lockConn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, lockKey)
	}()

	rec, reused, err := s.ensureRequest(ctx, in, window)
	if err != nil {
		return Report{}, err
	}
	report.Request = rec
	if reused {
		report.Notes = append(report.Notes, "request id already exists; its confirmation history is preserved and items are idempotent")
	}

	executed := make([]ItemReport, 0, len(planned))
	for _, p := range planned {
		item, err := s.applyItemWithRetry(ctx, in.ID, window, p)
		if err != nil {
			return Report{}, err
		}
		executed = append(executed, item)
	}

	journal, err := s.Journal(ctx, in.ID)
	if err != nil {
		return Report{}, err
	}
	report.Items = executed
	report.Counts = countOutcomes(executed)
	report.Conflicts = conflictItems(executed)
	report.Journal = journal
	return report, nil
}

func (s *Service) applyItemWithRetry(ctx context.Context, requestID string, window Window, p planned) (ItemReport, error) {
	var last ItemReport
	var err error
	for attempt := 0; attempt < 2; attempt++ {
		last, err = s.applyItem(ctx, requestID, p)
		if err == nil {
			return last, nil
		}
		if !errors.Is(err, errRace) {
			return ItemReport{}, err
		}
	}
	return ItemReport{}, fmt.Errorf("apply commit %d: %w", p.cand.Ref.Commit, err)
}

// applyItem re-checks the current primary state inside one transaction,
// performs at most the missing inserts, and records the journal row. Data
// mutation and journal confirmation commit together.
func (s *Service) applyItem(ctx context.Context, requestID string, p planned) (ItemReport, error) {
	c := p.cand
	tx, err := s.primary.Begin(ctx)
	if err != nil {
		return ItemReport{}, fmt.Errorf("begin repair transaction for commit %d: %w", c.Ref.Commit, err)
	}
	defer tx.Rollback(ctx)

	adm, err := loadAdmissionForUpdate(ctx, tx, c)
	if err != nil {
		return ItemReport{}, err
	}
	leg, err := loadLegacyForUpdate(ctx, tx, c)
	if err != nil {
		return ItemReport{}, err
	}
	owner, err := loadCommitOwnerForUpdate(ctx, tx, c.Ref.Commit, c.Ref.EventID)
	if err != nil {
		return ItemReport{}, err
	}
	decision := classify(c, adm, leg, owner)

	item := ItemReport{
		Commit:         c.Ref.Commit,
		EventID:        c.Ref.EventID,
		Key:            c.Key,
		Outcome:        decision.Outcome,
		SourceDigest:   c.Digest,
		ExistingDigest: decision.ExistingDigest,
		ExistingCommit: decision.ExistingCommit,
		Detail:         decision.Detail,
	}
	if adm != nil && item.ExistingDigest == "" && decision.Outcome != OutcomeRestored {
		item.ExistingDigest = adm.Digest
	}

	appliedParts := []string{}
	if decision.Outcome == OutcomeRestored {
		for _, part := range decision.RestoredParts {
			switch part {
			case PartAdmissions:
				if err := insertAdmission(ctx, tx, c); err != nil {
					var pgErr *pgconn.PgError
					if errors.As(err, &pgErr) && pgErr.Code == "23505" {
						return ItemReport{}, fmt.Errorf("%w: admission unique collision", errRace)
					}
					return ItemReport{}, err
				}
				appliedParts = append(appliedParts, PartAdmissions)
				adm = &primaryAdmission{Commit: c.Ref.Commit, EventID: c.Ref.EventID, Key: c.Key,
					Boot: c.Boot, Digest: c.Digest, ContentDigest: c.Digest, Revision: c.Revision,
					AcceptedAt: c.AcceptedAt}
			case PartLegacyFrames:
				if err := insertLegacyFrame(ctx, tx, c); err != nil {
					var pgErr *pgconn.PgError
					if errors.As(err, &pgErr) && pgErr.Code == "23505" {
						return ItemReport{}, fmt.Errorf("%w: legacy frame unique collision", errRace)
					}
					return ItemReport{}, err
				}
				appliedParts = append(appliedParts, PartLegacyFrames)
			case PartHead:
				if err := upsertHead(ctx, tx, c); err != nil {
					return ItemReport{}, err
				}
				appliedParts = append(appliedParts, PartHead)
			}
		}
		item.RestoredParts = appliedParts
		item.Outcome = OutcomeRestored
		if len(appliedParts) == 0 {
			item.Outcome = OutcomeAlreadyMatched
		}
	}

	partsJournal := stringsJoinComma(item.RestoredParts)
	if _, err := tx.Exec(ctx, `
		INSERT INTO backfill_items(request_id,commit_no,event_id,tenant,source,epoch,sequence,
			outcome,restored_parts,source_digest,existing_digest,existing_commit,detail)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
		ON CONFLICT (request_id, commit_no) DO NOTHING`,
		requestID, c.Ref.Commit, c.Ref.EventID, c.Key.Tenant, c.Key.Source, c.Key.Epoch, c.Key.Sequence,
		item.Outcome, partsJournal, c.Digest, item.ExistingDigest, item.ExistingCommit, item.Detail); err != nil {
		return ItemReport{}, fmt.Errorf("record backfill confirmation for commit %d: %w", c.Ref.Commit, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return ItemReport{}, fmt.Errorf("commit repair for commit %d: %w", c.Ref.Commit, err)
	}
	return item, nil
}

func insertAdmission(ctx context.Context, tx pgx.Tx, c candidate) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO admissions(commit_no,event_id,tenant,source,epoch,sequence,
			boot,payload,digest,route_revision,accepted_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
		c.Ref.Commit, c.Ref.EventID, c.Key.Tenant, c.Key.Source, c.Key.Epoch, c.Key.Sequence,
		c.Boot, c.Canonical, c.Digest, c.Revision, c.AcceptedAt)
	if err != nil {
		return fmt.Errorf("restore admissions row: %w", err)
	}
	return nil
}

func insertLegacyFrame(ctx context.Context, tx pgx.Tx, c candidate) error {
	sample := c.Sample.Normalized()
	tags, err := json.Marshal(sample.Tags)
	if err != nil {
		return fmt.Errorf("encode legacy tags: %w", err)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO legacy_frames(tenant,source,epoch,sequence,commit_no,event_id,
			body_kind,observed_at,reading,units,tags,message)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
		c.Key.Tenant, c.Key.Source, c.Key.Epoch, c.Key.Sequence, c.Ref.Commit, c.Ref.EventID,
		sample.Kind, sample.ObservedAt.Format(time.RFC3339Nano), sample.Reading, sample.Units,
		tags, sample.Message)
	if err != nil {
		return fmt.Errorf("restore legacy_frames row: %w", err)
	}
	return nil
}

// upsertHead mirrors the admission write path: an historical restore never
// regresses a newer device head.
func upsertHead(ctx context.Context, tx pgx.Tx, c candidate) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO accepted_heads(tenant,source,epoch,sequence,commit_no)
		VALUES ($1,$2,$3,$4,$5)
		ON CONFLICT (tenant,source) DO UPDATE
		SET epoch=excluded.epoch,sequence=excluded.sequence,commit_no=excluded.commit_no
		WHERE (excluded.epoch,excluded.sequence) >
			(accepted_heads.epoch,accepted_heads.sequence)`,
		c.Key.Tenant, c.Key.Source, c.Key.Epoch, c.Key.Sequence, c.Ref.Commit)
	if err != nil {
		return fmt.Errorf("advance accepted head on restore: %w", err)
	}
	return nil
}

func loadAdmissionForUpdate(ctx context.Context, tx pgx.Tx, c candidate) (*primaryAdmission, error) {
	var a primaryAdmission
	var payload []byte
	err := tx.QueryRow(ctx, `
		SELECT commit_no,event_id,tenant,source,epoch,sequence,boot,payload,digest,route_revision,accepted_at
		FROM admissions WHERE event_id=$1 FOR UPDATE`, c.Ref.EventID).Scan(
		&a.Commit, &a.EventID, &a.Key.Tenant, &a.Key.Source, &a.Key.Epoch, &a.Key.Sequence,
		&a.Boot, &payload, &a.Digest, &a.Revision, &a.AcceptedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		// A corrupted row may carry the natural key but a derived event id.
		err = tx.QueryRow(ctx, `
			SELECT commit_no,event_id,tenant,source,epoch,sequence,boot,payload,digest,route_revision,accepted_at
			FROM admissions WHERE tenant=$1 AND source=$2 AND epoch=$3 AND sequence=$4 FOR UPDATE`,
			c.Key.Tenant, c.Key.Source, c.Key.Epoch, c.Key.Sequence).Scan(
			&a.Commit, &a.EventID, &a.Key.Tenant, &a.Key.Source, &a.Key.Epoch, &a.Key.Sequence,
			&a.Boot, &payload, &a.Digest, &a.Revision, &a.AcceptedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
	}
	if err != nil {
		return nil, fmt.Errorf("lock existing admission: %w", err)
	}
	a.Payload = payload
	var sample identity.Sample
	if json.Unmarshal(payload, &sample) == nil {
		if _, digest, err := sample.Encode(); err == nil {
			a.ContentDigest = digest
		}
	}
	return &a, nil
}

func loadLegacyForUpdate(ctx context.Context, tx pgx.Tx, c candidate) (*primaryLegacy, error) {
	l, err := queryLegacyForUpdate(ctx, tx, `
		SELECT commit_no,event_id,tenant,source,epoch,sequence,body_kind,observed_at,
			reading,units,tags,message
		FROM legacy_frames WHERE commit_no=$1 FOR UPDATE`, c.Ref.Commit)
	if err != nil {
		return nil, err
	}
	if l != nil {
		return l, nil
	}
	return queryLegacyForUpdate(ctx, tx, `
		SELECT commit_no,event_id,tenant,source,epoch,sequence,body_kind,observed_at,
			reading,units,tags,message
		FROM legacy_frames WHERE tenant=$1 AND source=$2 AND epoch=$3 AND sequence=$4 FOR UPDATE`,
		c.Key.Tenant, c.Key.Source, c.Key.Epoch, c.Key.Sequence)
}

func queryLegacyForUpdate(ctx context.Context, tx pgx.Tx, query string, args ...any) (*primaryLegacy, error) {
	l := &primaryLegacy{}
	var stamp string
	var tags []byte
	var sample identity.Sample
	err := tx.QueryRow(ctx, query, args...).Scan(&l.Commit, &l.EventID, &l.Key.Tenant, &l.Key.Source,
		&l.Key.Epoch, &l.Key.Sequence, &sample.Kind, &stamp, &sample.Reading, &sample.Units,
		&tags, &sample.Message)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("lock existing legacy frame: %w", err)
	}
	observed, err := time.Parse(time.RFC3339Nano, stamp)
	if err != nil {
		l.Invalid = "legacy timestamp cannot be decoded"
		return l, nil
	}
	sample.ObservedAt = observed
	if err := json.Unmarshal(tags, &sample.Tags); err != nil {
		l.Invalid = "legacy tags cannot be decoded"
		return l, nil
	}
	if _, digest, err := sample.Encode(); err != nil {
		l.Invalid = "legacy sample fails validation: " + err.Error()
	} else {
		l.Fingerprint = digest
	}
	return l, nil
}

func loadCommitOwnerForUpdate(ctx context.Context, tx pgx.Tx, commit int64, eventID string) (*primaryAdmission, error) {
	var a primaryAdmission
	err := tx.QueryRow(ctx, `SELECT commit_no,event_id,digest FROM admissions WHERE commit_no=$1 FOR UPDATE`, commit).
		Scan(&a.Commit, &a.EventID, &a.Digest)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("lock commit occupancy: %w", err)
	}
	if a.EventID == eventID {
		return nil, nil
	}
	return &a, nil
}

func stringsJoinComma(parts []string) string {
	if len(parts) == 0 {
		return ""
	}
	out := ""
	for i, p := range parts {
		if i > 0 {
			out += ","
		}
		out += p
	}
	return out
}
