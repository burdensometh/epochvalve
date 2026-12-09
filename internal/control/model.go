package control

import (
	_ "embed"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"epochvalve/internal/identity"
)

//go:embed schema.sql
var Schema string

//go:embed handover.sql
var HandoverSchema string

const (
	Legacy    = "legacy"
	Target    = "target"
	Pending   = "pending"
	Approved  = "approved"
	Cancelled = "cancelled"
)

var (
	ErrRoutingPrecondition = errors.New("routing precondition failed")
	ErrChangeMissing       = errors.New("routing change not found")
	ErrNotCaughtUp         = errors.New("target receipts have not reached the frozen fence")
)

var changePattern = regexp.MustCompile("^[a-z0-9][a-z0-9._-]{0,75}$")

type State struct {
	Revision  int64     `json:"revision"`
	Mode      string    `json:"mode"`
	Fence     int64     `json:"fence"`
	UpdatedAt time.Time `json:"updated_at"`
}

type Request struct {
	ID               string `json:"id"`
	ExpectedRevision int64  `json:"expected_revision"`
	Destination      string `json:"destination"`
	Reason           string `json:"reason"`
}

func ValidateID(id string) error {
	if !changePattern.MatchString(id) {
		return fmt.Errorf("%w: malformed change id", identity.ErrInvalid)
	}
	return nil
}

func (r Request) Validate() error {
	if err := ValidateID(r.ID); err != nil {
		return err
	}
	if r.ExpectedRevision < 1 || (r.Destination != Legacy && r.Destination != Target) {
		return fmt.Errorf("%w: malformed destination or expected revision", identity.ErrInvalid)
	}
	if len(r.Reason) > 512 || strings.TrimSpace(r.Reason) == "" ||
		strings.ContainsRune(r.Reason, 0) || !utf8.ValidString(r.Reason) {
		return fmt.Errorf("%w: invalid reason", identity.ErrInvalid)
	}
	return nil
}

type Change struct {
	ID               string     `json:"id"`
	ExpectedRevision int64      `json:"expected_revision"`
	SourceMode       string     `json:"source_mode"`
	Destination      string     `json:"destination"`
	Fence            int64      `json:"fence"`
	Reason           string     `json:"reason"`
	Status           string     `json:"state"`
	ResultRevision   *int64     `json:"result_revision,omitempty"`
	RequestedAt      time.Time  `json:"requested_at"`
	ResolvedAt       *time.Time `json:"resolved_at,omitempty"`
}

type Revision struct {
	Number    int64     `json:"revision"`
	Mode      string    `json:"mode"`
	Fence     int64     `json:"fence"`
	ChangeID  *string   `json:"change_id,omitempty"`
	AppliedAt time.Time `json:"applied_at"`
}

type Coverage struct {
	Fence          int64   `json:"fence"`
	CheckedThrough int64   `json:"checked_through"`
	Matched        int64   `json:"matched"`
	Missing        int64   `json:"missing"`
	WrongIdentity  int64   `json:"wrong_identity"`
	FirstFailures  []int64 `json:"first_failures"`
}

func (c Coverage) Complete() bool {
	return c.CheckedThrough == c.Fence && c.Missing == 0 && c.WrongIdentity == 0 &&
		c.Matched == c.Fence
}

func (c *Coverage) logFailure(commit int64) {
	if len(c.FirstFailures) < 20 {
		c.FirstFailures = append(c.FirstFailures, commit)
	}
}

type CoverageError struct {
	Result Coverage
}

func (e *CoverageError) Error() string {
	return fmt.Sprintf("%s %d (missing %d, mismatched %d)", ErrNotCaughtUp,
		e.Result.Fence, e.Result.Missing, e.Result.WrongIdentity)
}

func (e *CoverageError) Unwrap() error {
	return ErrNotCaughtUp
}
