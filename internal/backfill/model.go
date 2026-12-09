// Package backfill repairs the legacy (primary) layout from the confirmed
// target evidence.
//
// The normal delivery direction is legacy admission -> broker -> target
// projection. Before a rollback drill an operator may discover that the old
// library lost a fact that the target layout and the target receipt history
// still hold. This package restores exactly those missing legacy records for
// one explicitly selected commit scope. It never overwrites an existing record:
// a same identity carrying different content is reported as a conflict and the
// original row is preserved. Every applied run leaves an append-only
// confirmation journal, so repeating the same scope neither duplicates facts
// nor mutates the confirmation history.
package backfill

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"
	"time"

	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
)

var requestIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{0,63}$`)

const (
	// MaxWindow bounds one repair run; larger scopes are paged with --after.
	MaxWindow = 4096

	OutcomeRestored       = "restored"
	OutcomeAlreadyMatched = "already_matched"
	OutcomeConflict       = "conflict"
	OutcomeSkipped        = "skipped"

	PartAdmissions   = "admissions"
	PartLegacyFrames = "legacy_frames"
	PartHead         = "accepted_heads"
)

var (
	// ErrInvalidScope is wrapped with identity.ErrInvalid so the HTTP layer
	// reports bad scopes as 400.
	ErrInvalidScope = fmt.Errorf("%w: invalid backfill scope", identity.ErrInvalid)
	// ErrScopeMismatch is wrapped with identity.ErrConflict so reusing a
	// request id for another scope is reported as 409.
	ErrScopeMismatch = fmt.Errorf("%w: backfill request id already belongs to another scope", identity.ErrConflict)
)

// Input is the operator-selected repair scope. Through == 0 means "use the
// current primary acceptance watermark" (resolved at run start and echoed in
// the report). Tenant/Source are optional device filters; either both are set
// or neither.
type Input struct {
	ID      string `json:"id"`
	After   int64  `json:"after"`
	Through int64  `json:"through"`
	Tenant  string `json:"tenant"`
	Source  string `json:"source"`
	Reason  string `json:"reason"`
	Apply   bool   `json:"apply"`
}

// Window is the resolved commit interval (After, Through].
type Window struct {
	After   int64 `json:"after"`
	Through int64 `json:"through"`
}

// ItemReport is one per-event conclusion.
type ItemReport struct {
	Commit         int64        `json:"commit"`
	EventID        string       `json:"event_id"`
	Key            identity.Key `json:"key"`
	Outcome        string       `json:"outcome"`
	RestoredParts  []string     `json:"restored_parts,omitempty"`
	SourceDigest   string       `json:"source_digest,omitempty"`
	ExistingDigest string       `json:"existing_digest,omitempty"`
	ExistingCommit int64        `json:"existing_commit,omitempty"`
	Detail         string       `json:"detail,omitempty"`
	RecordedAt     *time.Time   `json:"recorded_at,omitempty"`
}

// RequestRecord is the durable scope request row.
type RequestRecord struct {
	ID          string    `json:"id"`
	After       int64     `json:"after"`
	Through     int64     `json:"through"`
	Tenant      string    `json:"tenant"`
	Source      string    `json:"source"`
	Reason      string    `json:"reason"`
	Apply       bool      `json:"apply"`
	ScopeDigest string    `json:"scope_digest"`
	CreatedAt   time.Time `json:"created_at"`
}

// Journal is the append-only confirmation history of one request id.
type Journal struct {
	Request RequestRecord `json:"request"`
	Items   []ItemReport  `json:"items"`
}

// Report is the machine-readable result of a plan or apply run.
type Report struct {
	Request          RequestRecord  `json:"request"`
	Apply            bool           `json:"apply"`
	Window           Window         `json:"window"`
	PrimaryWatermark int64          `json:"primary_watermark"`
	TargetWatermark  int64          `json:"target_receipt_watermark"`
	Candidates       int            `json:"candidates"`
	Counts           map[string]int `json:"counts"`
	Items            []ItemReport   `json:"items"`
	Conflicts        []ItemReport   `json:"conflicts"`
	Journal          *Journal       `json:"journal,omitempty"`
	Notes            []string       `json:"notes,omitempty"`
}

func (in Input) device() (identity.Device, bool, error) {
	if in.Tenant == "" && in.Source == "" {
		return identity.Device{}, false, nil
	}
	if in.Tenant == "" || in.Source == "" {
		return identity.Device{}, false, fmt.Errorf("%w: tenant and source filters must be supplied together", ErrInvalidScope)
	}
	device := identity.Device{Tenant: in.Tenant, Source: in.Source}
	if err := device.Validate(); err != nil {
		return identity.Device{}, false, fmt.Errorf("%w: %v", ErrInvalidScope, err)
	}
	return device, true, nil
}

// Validate checks the operator input. It does not resolve Through == 0.
// An empty ID is allowed; Run derives a deterministic scope id.
func (in Input) Validate() error {
	if in.ID != "" && !requestIDPattern.MatchString(in.ID) {
		return fmt.Errorf("%w: malformed request id %q", ErrInvalidScope, in.ID)
	}
	if in.After < 0 {
		return fmt.Errorf("%w: after must be nonnegative", ErrInvalidScope)
	}
	if in.Through != 0 && (in.Through <= in.After || in.Through-in.After > MaxWindow) {
		return fmt.Errorf("%w: window must satisfy after < through and span at most %d commits",
			ErrInvalidScope, MaxWindow)
	}
	if _, _, err := in.device(); err != nil {
		return err
	}
	if in.Apply {
		reason := strings.TrimSpace(in.Reason)
		if reason == "" || len(reason) > 512 || strings.ContainsRune(reason, 0) {
			return fmt.Errorf("%w: apply requires a non-empty reason of at most 512 bytes", ErrInvalidScope)
		}
	}
	return nil
}

// ScopeDigest fingerprints the selected scope so a reused request id cannot
// silently target a different interval or device filter.
func ScopeDigest(after, through int64, tenant, source string) string {
	raw := fmt.Sprintf("%d|%d|%s|%s", after, through, tenant, source)
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

// DefaultID derives a stable request id from the scope. Re-running the same
// scope therefore reuses the same confirmation journal by default.
func DefaultID(after, through int64, tenant, source string) string {
	id := fmt.Sprintf("bf-%d-%d", after, through)
	if tenant != "" || source != "" {
		id += "-" + tenant + "-" + source
	}
	if len(id) <= 63 {
		return id
	}
	digest := ScopeDigest(after, through, tenant, source)
	return fmt.Sprintf("bf-%d-%d-%s", after, through, digest[:12])
}

// scopeLockKey returns a stable bigint advisory-lock key for the scope.
func scopeLockKey(after, through int64, tenant, source string) int64 {
	sum := sha256.Sum256([]byte(ScopeDigest(after, through, tenant, source)))
	// Use the first 8 bytes as a positive-ish int64 key.
	var key int64
	for i := 0; i < 8; i++ {
		key = key<<8 | int64(sum[i])
	}
	if key < 0 {
		key = -key
	}
	return key
}

// candidate is one confirmed target fact inside the scope.
type candidate struct {
	Ref        ledger.Reference
	Key        identity.Key
	Boot       string
	Sample     identity.Sample
	Canonical  []byte
	Digest     string
	Revision   int64
	AcceptedAt time.Time
}

// primaryAdmission is the legacy authority row as observed during a scan.
type primaryAdmission struct {
	Commit        int64
	EventID       string
	Key           identity.Key
	Boot          string
	Payload       []byte
	Digest        string
	ContentDigest string // fingerprint recomputed from Payload; "" if undecodable
	Revision      int64
	AcceptedAt    time.Time
}

// primaryLegacy is the denormalized legacy frame as observed during a scan.
type primaryLegacy struct {
	Commit      int64
	EventID     string
	Key         identity.Key
	Fingerprint string
	Invalid     string
}

// decision is the pure classification of one candidate against the current
// primary state. It is kept separate from SQL so the conflict rules are
// unit-testable.
type decision struct {
	Outcome        string
	RestoredParts  []string
	ExistingDigest string
	ExistingCommit int64
	Detail         string
}

// classify decides what the repair should do for one confirmed target event.
// adm/leg are nil when the corresponding old-library fact is absent.
func classify(c candidate, adm *primaryAdmission, leg *primaryLegacy, commitOwner *primaryAdmission) decision {
	sourceDigest := c.Digest

	if adm == nil {
		if commitOwner != nil && commitOwner.Commit == c.Ref.Commit && commitOwner.EventID != c.Ref.EventID {
			return decision{
				Outcome:        OutcomeConflict,
				ExistingDigest: commitOwner.Digest,
				ExistingCommit: commitOwner.Commit,
				Detail:         fmt.Sprintf("commit %d is occupied by a different event %s", c.Ref.Commit, commitOwner.EventID),
			}
		}
		return decision{
			Outcome:       OutcomeRestored,
			RestoredParts: []string{PartAdmissions, PartLegacyFrames, PartHead},
			Detail:        "legacy fact missing; restoring admission, legacy frame and head pointer from confirmed target evidence",
		}
	}

	// An admission row exists for the event identity. Verify it is the same
	// fact as the confirmed target evidence.
	var mismatches []string
	if adm.Commit != c.Ref.Commit {
		mismatches = append(mismatches, fmt.Sprintf("commit %d != confirmed %d", adm.Commit, c.Ref.Commit))
	}
	if adm.EventID != c.Ref.EventID || adm.Key != c.Key {
		mismatches = append(mismatches, "event identity/natural key differs")
	}
	if adm.Boot != c.Boot {
		mismatches = append(mismatches, "boot differs")
	}
	if adm.Revision != c.Revision {
		mismatches = append(mismatches, "route revision differs")
	}
	if !adm.AcceptedAt.Equal(c.AcceptedAt) {
		mismatches = append(mismatches, "accepted_at differs")
	}
	if adm.Digest != sourceDigest {
		mismatches = append(mismatches, fmt.Sprintf("authority digest %s != confirmed digest %s", adm.Digest, sourceDigest))
	}
	if adm.ContentDigest == "" {
		mismatches = append(mismatches, "authority payload cannot be decoded as a canonical sample")
	} else if adm.ContentDigest != adm.Digest {
		mismatches = append(mismatches, fmt.Sprintf("authority stored digest %s disagrees with payload fingerprint %s", adm.Digest, adm.ContentDigest))
	}
	if len(mismatches) > 0 {
		return decision{
			Outcome:        OutcomeConflict,
			ExistingDigest: adm.Digest,
			ExistingCommit: adm.Commit,
			Detail:         "same event identity with different legacy content/metadata: " + strings.Join(mismatches, "; "),
		}
	}

	// Authority row matches. The physical legacy frame may still be missing
	// or divergent.
	if leg == nil {
		return decision{
			Outcome:       OutcomeRestored,
			RestoredParts: []string{PartLegacyFrames, PartHead},
			Detail:        "admission present but legacy_frames record missing; rebuilding physical frame",
		}
	}
	if leg.Invalid != "" {
		return decision{
			Outcome:        OutcomeConflict,
			ExistingDigest: leg.Fingerprint,
			ExistingCommit: leg.Commit,
			Detail:         "existing legacy frame cannot be decoded: " + leg.Invalid,
		}
	}
	if leg.EventID != c.Ref.EventID || leg.Key != c.Key || leg.Fingerprint != sourceDigest {
		return decision{
			Outcome:        OutcomeConflict,
			ExistingDigest: leg.Fingerprint,
			ExistingCommit: leg.Commit,
			Detail: fmt.Sprintf("same event identity but legacy frame content differs (legacy digest %s, confirmed digest %s); original row preserved",
				leg.Fingerprint, sourceDigest),
		}
	}
	return decision{Outcome: OutcomeAlreadyMatched}
}

func countOutcomes(items []ItemReport) map[string]int {
	counts := map[string]int{}
	for _, item := range items {
		counts[item.Outcome]++
	}
	return counts
}

func conflictItems(items []ItemReport) []ItemReport {
	conflicts := make([]ItemReport, 0)
	for _, item := range items {
		if item.Outcome == OutcomeConflict {
			conflicts = append(conflicts, item)
		}
	}
	return conflicts
}
