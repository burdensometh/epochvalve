package control

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
	"github.com/jackc/pgx/v5"
)

// ErrHandoverMissing reports that a route change has no frozen handover
// manifest, typically because it has not been approved yet.
var ErrHandoverMissing = errors.New("handover manifest not found")

// ErrNotDelivered reports that a manifest has not yet had every segment
// confirmed, so no delivery digest is final.
var ErrNotDelivered = errors.New("handover manifest is not fully delivered")

const (
	// HandoverSegmentSize bounds how many receipts one verifiable segment
	// carries. The value is frozen per manifest so older manifests remain
	// interpretable if the default changes later.
	HandoverSegmentSize = 64
	handoverMaxSegments = 16
)

var digestPattern = regexp.MustCompile("^[0-9a-f]{64}$")

// HandoverSummary is the delivery result attached to an approved route
// change. It is frozen at approval time and only advances as segments are
// confirmed.
type HandoverSummary struct {
	ChangeID         string     `json:"change_id"`
	Fence            int64      `json:"fence"`
	Revision         int64      `json:"revision"`
	ReceiptCount     int64      `json:"receipt_count"`
	SegmentSize      int        `json:"segment_size"`
	TotalSegments    int        `json:"total_segments"`
	VerifiedSegments int        `json:"verified_segments"`
	VerifiedThrough  int64      `json:"verified_through"`
	Complete         bool       `json:"complete"`
	DeliveryDigest   *string    `json:"delivery_digest,omitempty"`
	CreatedAt        time.Time  `json:"created_at"`
	CompletedAt      *time.Time `json:"completed_at,omitempty"`
}

// HandoverSegment is one resumable slice of the frozen manifest. From and
// Through are receipt positions in the manifest, independent of commit
// numbers so late-arriving frames cannot shift the window.
type HandoverSegment struct {
	Segment  int                `json:"segment"`
	From     int64              `json:"from"`
	Through  int64              `json:"through"`
	Digest   string             `json:"digest"`
	Receipts []ledger.Reference `json:"receipts"`
}

type HandoverPage struct {
	Handover  HandoverSummary   `json:"handover"`
	Segments  []HandoverSegment `json:"segments"`
	NextAfter *int              `json:"next_after,omitempty"`
}

type HandoverConfirmation struct {
	ChangeID  string          `json:"change_id"`
	RequestID string          `json:"request_id"`
	Segment   int             `json:"segment"`
	Digest    string          `json:"digest"`
	Applied   bool            `json:"applied"`
	Duplicate bool            `json:"duplicate"`
	Handover  HandoverSummary `json:"handover"`
}

// ConfirmationInput is the body accepted by the confirm endpoint.
type ConfirmationInput struct {
	RequestID string `json:"request_id"`
	Digest    string `json:"digest"`
}

func validateRequestID(id string) error {
	if !changePattern.MatchString(id) {
		return fmt.Errorf("%w: malformed confirmation request id", identity.ErrInvalid)
	}
	return nil
}

func (c ConfirmationInput) Validate() error {
	if err := validateRequestID(c.RequestID); err != nil {
		return err
	}
	if !digestPattern.MatchString(c.Digest) {
		return fmt.Errorf("%w: malformed segment digest", identity.ErrInvalid)
	}
	return nil
}

func segmentFingerprint(changeID string, fence, revision int64, size, segment int, refs []ledger.Reference) string {
	var builder strings.Builder
	fmt.Fprintf(&builder, "handover/v1/%s/%d/%d/%d/%d/%d", changeID, fence, revision, size, segment, len(refs))
	for _, ref := range refs {
		fmt.Fprintf(&builder, "\n%d:%s", ref.Commit, ref.EventID)
	}
	sum := sha256.Sum256([]byte(builder.String()))
	return hex.EncodeToString(sum[:])
}

func deliveryFingerprint(changeID string, fence, revision int64, count int64, digests []string) string {
	var builder strings.Builder
	fmt.Fprintf(&builder, "handover-delivery/v1/%s/%d/%d/%d", changeID, fence, revision, count)
	for number, digest := range digests {
		fmt.Fprintf(&builder, "\n%d:%s", number, digest)
	}
	sum := sha256.Sum256([]byte(builder.String()))
	return hex.EncodeToString(sum[:])
}

// segmentBounds returns the manifest positions covered by a segment. Position
// windows are independent of commit numbers so later admissions cannot shift
// an already frozen manifest.
func segmentBounds(count int64, size, segment int) (int64, int64) {
	from := int64(segment) * int64(size)
	through := min(from+int64(size), count)
	return from, through
}

// -------------------------------------------------------------------------
// manifest creation (runs inside the approval transaction)

func writeManifest(ctx context.Context, tx pgx.Tx, change Change, revision int64, receipts []ledger.Reference) error {
	count := int64(len(receipts))
	size := HandoverSegmentSize
	total := int((count + int64(size) - 1) / int64(size))
	var digest *string
	if total == 0 {
		empty := deliveryFingerprint(change.ID, change.Fence, revision, 0, nil)
		digest = &empty
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO handover_manifests(change_id,fence,revision,segment_size,receipt_count,
			total_segments,verified_segments,verified_through,delivery_digest,completed_at)
		VALUES ($1,$2,$3,$4,$5,$6,0,0,$7,
			CASE WHEN $6=0 THEN clock_timestamp() ELSE NULL END)`,
		change.ID, change.Fence, revision, size, count, total, digest)
	if err != nil {
		return fmt.Errorf("store handover manifest: %w", err)
	}
	if count == 0 {
		return nil
	}
	if err := insertManifestReceipts(ctx, tx, change.ID, receipts); err != nil {
		return err
	}
	return nil
}

func insertManifestReceipts(ctx context.Context, tx pgx.Tx, changeID string, receipts []ledger.Reference) error {
	positions := make([]int64, len(receipts))
	commits := make([]int64, len(receipts))
	events := make([]string, len(receipts))
	for i, ref := range receipts {
		positions[i] = int64(i)
		commits[i] = ref.Commit
		events[i] = ref.EventID
	}
	const chunk = 512
	for start := 0; start < len(receipts); start += chunk {
		end := min(start+chunk, len(receipts))
		_, err := tx.Exec(ctx, `
			INSERT INTO handover_receipts(change_id,position,commit_no,event_id)
			SELECT $1, p, c, e
			FROM unnest($2::bigint[],$3::bigint[],$4::text[]) AS t(p, c, e)`,
			changeID, positions[start:end], commits[start:end], events[start:end])
		if err != nil {
			return fmt.Errorf("store handover receipts: %w", err)
		}
	}
	return nil
}

// -------------------------------------------------------------------------
// reading

func scanSummary(row pgx.Row) (HandoverSummary, error) {
	var summary HandoverSummary
	err := row.Scan(&summary.ChangeID, &summary.Fence, &summary.Revision, &summary.ReceiptCount,
		&summary.SegmentSize, &summary.TotalSegments, &summary.VerifiedSegments,
		&summary.VerifiedThrough, &summary.DeliveryDigest, &summary.CreatedAt, &summary.CompletedAt)
	if err != nil {
		return HandoverSummary{}, err
	}
	summary.Complete = summary.CompletedAt != nil && summary.VerifiedSegments == summary.TotalSegments
	return summary, nil
}

const summaryColumns = `change_id,fence,revision,receipt_count,segment_size,total_segments,
	verified_segments,verified_through,delivery_digest,created_at,completed_at`

func loadSummary(ctx context.Context, db queryRower, changeID string) (*HandoverSummary, error) {
	summary, err := scanSummary(db.QueryRow(ctx,
		"SELECT "+summaryColumns+" FROM handover_manifests WHERE change_id=$1", changeID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read handover manifest: %w", err)
	}
	return &summary, nil
}

func lockSummary(ctx context.Context, tx pgx.Tx, changeID string) (HandoverSummary, error) {
	summary, err := scanSummary(tx.QueryRow(ctx,
		"SELECT "+summaryColumns+" FROM handover_manifests WHERE change_id=$1 FOR UPDATE", changeID))
	if errors.Is(err, pgx.ErrNoRows) {
		return HandoverSummary{}, ErrHandoverMissing
	}
	if err != nil {
		return HandoverSummary{}, fmt.Errorf("lock handover manifest: %w", err)
	}
	return summary, nil
}

type queryer interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func segmentReceipts(ctx context.Context, db queryer, changeID string, from, through int64) ([]ledger.Reference, error) {
	rows, err := db.Query(ctx, `
		SELECT commit_no,event_id FROM handover_receipts
		WHERE change_id=$1 AND position>=$2 AND position<$3 ORDER BY position`,
		changeID, from, through)
	if err != nil {
		return nil, fmt.Errorf("read handover segment: %w", err)
	}
	defer rows.Close()
	result := make([]ledger.Reference, 0, through-from)
	for rows.Next() {
		var ref ledger.Reference
		if err := rows.Scan(&ref.Commit, &ref.EventID); err != nil {
			return nil, fmt.Errorf("decode handover receipt: %w", err)
		}
		result = append(result, ref)
	}
	return result, rows.Err()
}

func (s *Service) Handover(ctx context.Context, id string, after, limit int) (HandoverPage, error) {
	if err := ValidateID(id); err != nil {
		return HandoverPage{}, err
	}
	summary, err := s.handoverSummary(ctx, id)
	if err != nil {
		return HandoverPage{}, err
	}
	if after < 0 {
		after = summary.VerifiedSegments
	}
	if limit < 1 || limit > handoverMaxSegments {
		return HandoverPage{}, fmt.Errorf("%w: invalid handover segment page", identity.ErrInvalid)
	}
	if after > summary.TotalSegments {
		return HandoverPage{}, fmt.Errorf("%w: handover page starts beyond the manifest", identity.ErrInvalid)
	}
	page := HandoverPage{Handover: *summary, Segments: []HandoverSegment{}}
	stop := min(after+limit, summary.TotalSegments)
	for segment := after; segment < stop; segment++ {
		from, through := segmentBounds(summary.ReceiptCount, summary.SegmentSize, segment)
		refs, err := segmentReceipts(ctx, s.pool, id, from, through)
		if err != nil {
			return HandoverPage{}, err
		}
		page.Segments = append(page.Segments, HandoverSegment{
			Segment: segment, From: from, Through: through,
			Digest:   segmentFingerprint(id, summary.Fence, summary.Revision, summary.SegmentSize, segment, refs),
			Receipts: refs,
		})
	}
	if stop < summary.TotalSegments {
		next := stop
		page.NextAfter = &next
	}
	return page, nil
}

func (s *Service) handoverSummary(ctx context.Context, id string) (*HandoverSummary, error) {
	summary, err := loadSummary(ctx, s.pool, id)
	if err != nil {
		return nil, err
	}
	if summary == nil {
		return nil, ErrHandoverMissing
	}
	return summary, nil
}

// HandoverRecord exposes the delivery result stored against an approval.
func (s *Service) HandoverRecord(ctx context.Context, id string) (*HandoverSummary, error) {
	if err := ValidateID(id); err != nil {
		return nil, err
	}
	return s.handoverSummary(ctx, id)
}

// -------------------------------------------------------------------------
// confirmation

func (s *Service) Confirm(ctx context.Context, id string, segment int, input ConfirmationInput) (HandoverConfirmation, error) {
	if err := ValidateID(id); err != nil {
		return HandoverConfirmation{}, err
	}
	if err := input.Validate(); err != nil {
		return HandoverConfirmation{}, err
	}
	if segment < 0 {
		return HandoverConfirmation{}, fmt.Errorf("%w: negative segment", identity.ErrInvalid)
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return HandoverConfirmation{}, fmt.Errorf("begin handover confirmation: %w", err)
	}
	defer tx.Rollback(ctx)

	summary, err := lockSummary(ctx, tx, id)
	if err != nil {
		return HandoverConfirmation{}, err
	}
	if segment >= summary.TotalSegments {
		return HandoverConfirmation{}, fmt.Errorf("%w: segment is outside the manifest", ErrRoutingPrecondition)
	}
	from, through := segmentBounds(summary.ReceiptCount, summary.SegmentSize, segment)
	refs, err := segmentReceipts(ctx, tx, id, from, through)
	if err != nil {
		return HandoverConfirmation{}, err
	}
	expected := segmentFingerprint(id, summary.Fence, summary.Revision, summary.SegmentSize, segment, refs)
	if expected != input.Digest {
		return HandoverConfirmation{}, fmt.Errorf("%w: segment %d does not match this handover manifest",
			ErrRoutingPrecondition, segment)
	}

	var storedSegment int
	var storedDigest string
	err = tx.QueryRow(ctx, `
		SELECT segment_no,digest FROM handover_confirmations
		WHERE change_id=$1 AND request_id=$2`, id, input.RequestID).
		Scan(&storedSegment, &storedDigest)
	switch {
	case err == nil:
		if storedSegment != segment || storedDigest != input.Digest {
			return HandoverConfirmation{}, fmt.Errorf("%w: confirmation id reused with different input",
				ErrRoutingPrecondition)
		}
		// Replaying a stored request never advances the manifest again.
		// Applied reports this call's effect, so it is always false here; the
		// manifest state shows whether the segment was already covered.
		result := HandoverConfirmation{ChangeID: id, RequestID: input.RequestID, Segment: storedSegment,
			Digest: storedDigest, Applied: false, Duplicate: true, Handover: summary}
		if err := tx.Commit(ctx); err != nil {
			return HandoverConfirmation{}, fmt.Errorf("commit handover confirmation: %w", err)
		}
		return result, nil
	case !errors.Is(err, pgx.ErrNoRows):
		return HandoverConfirmation{}, fmt.Errorf("read handover confirmation: %w", err)
	}

	applied := false
	switch {
	case segment > summary.VerifiedSegments:
		return HandoverConfirmation{}, fmt.Errorf("%w: segment %d is ahead of verified segment %d",
			ErrRoutingPrecondition, segment, summary.VerifiedSegments)
	case segment < summary.VerifiedSegments:
		// Already delivered under an earlier confirmation request. The digest
		// still matched, so recording the retry is harmless but does not
		// advance the manifest again.
	default:
		applied = true
		summary.VerifiedSegments++
		summary.VerifiedThrough = through
		if summary.VerifiedSegments == summary.TotalSegments {
			stamp, err := completionStamp(ctx, tx, id, summary)
			if err != nil {
				return HandoverConfirmation{}, err
			}
			summary.CompletedAt = &stamp
			summary.DeliveryDigest = nil
			digest, err := deliveryDigest(ctx, tx, id, summary)
			if err != nil {
				return HandoverConfirmation{}, err
			}
			summary.DeliveryDigest = &digest
		}
		_, err = tx.Exec(ctx, `
			UPDATE handover_manifests SET verified_segments=$2,verified_through=$3,
				completed_at=$4,delivery_digest=$5 WHERE change_id=$1`,
			id, summary.VerifiedSegments, summary.VerifiedThrough,
			summary.CompletedAt, summary.DeliveryDigest)
		if err != nil {
			return HandoverConfirmation{}, fmt.Errorf("advance handover manifest: %w", err)
		}
	}
	summary.Complete = summary.CompletedAt != nil && summary.VerifiedSegments == summary.TotalSegments

	_, err = tx.Exec(ctx, `
		INSERT INTO handover_confirmations(change_id,request_id,segment_no,digest,applied,
			verified_segments_after) VALUES ($1,$2,$3,$4,$5,$6)`,
		id, input.RequestID, segment, input.Digest, applied, summary.VerifiedSegments)
	if err != nil {
		return HandoverConfirmation{}, fmt.Errorf("record handover confirmation: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return HandoverConfirmation{}, fmt.Errorf("commit handover confirmation: %w", err)
	}
	return HandoverConfirmation{ChangeID: id, RequestID: input.RequestID, Segment: segment,
		Digest: input.Digest, Applied: applied, Duplicate: false, Handover: summary}, nil
}

func completionStamp(ctx context.Context, tx pgx.Tx, id string, summary HandoverSummary) (time.Time, error) {
	if summary.CompletedAt != nil {
		return *summary.CompletedAt, nil
	}
	var stamp time.Time
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&stamp); err != nil {
		return time.Time{}, fmt.Errorf("stamp handover completion: %w", err)
	}
	return stamp, nil
}

func deliveryDigest(ctx context.Context, tx pgx.Tx, id string, summary HandoverSummary) (string, error) {
	digests := make([]string, 0, summary.TotalSegments)
	for segment := 0; segment < summary.TotalSegments; segment++ {
		from := int64(segment) * int64(summary.SegmentSize)
		through := min(from+int64(summary.SegmentSize), summary.ReceiptCount)
		refs, err := segmentReceipts(ctx, tx, id, from, through)
		if err != nil {
			return "", err
		}
		digests = append(digests, segmentFingerprint(id, summary.Fence, summary.Revision,
			summary.SegmentSize, segment, refs))
	}
	return deliveryFingerprint(id, summary.Fence, summary.Revision, summary.ReceiptCount, digests), nil
}

// snapshotReceipts reads the target receipts a pending approval covers
// through its frozen fence. The fence never moves, so receipts admitted
// afterwards cannot enter this snapshot, and the snapshot itself is taken
// from one target read so a projection advancing mid-read cannot mix pages.
func (s *Service) snapshotReceipts(ctx context.Context, through int64) ([]ledger.Reference, error) {
	if through < 0 {
		return nil, fmt.Errorf("%w: negative fence", identity.ErrInvalid)
	}
	return s.target.ReceiptSnapshot(ctx, through)
}
