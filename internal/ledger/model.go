package ledger

import (
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"epochvalve/internal/identity"
)

//go:embed primary.sql
var PrimarySchema string

//go:embed target.sql
var TargetSchema string

//go:embed projection_fingerprint.sql
var TargetFingerprintSchema string

var (
	ErrEventMissing       = errors.New("event not found")
	ErrProjectionConflict = errors.New("target has an incompatible event")
	ErrLeaseLost          = errors.New("outbox lease changed")
)

type Reference struct {
	Commit  int64  `json:"commit"`
	EventID string `json:"event_id"`
}

type Event struct {
	identity.Key
	Reference
	Boot          string          `json:"boot"`
	Body          identity.Sample `json:"body"`
	Digest        string          `json:"digest"`
	RouteRevision int64           `json:"route_revision"`
	AcceptedAt    time.Time       `json:"accepted_at"`
}

type Head struct {
	Device      identity.Device `json:"device"`
	ActiveEpoch int64           `json:"active_epoch"`
	Event       *Event          `json:"event"`
}

type Admission struct {
	identity.Key
	Reference
	Digest        string    `json:"digest"`
	RouteRevision int64     `json:"route_revision"`
	AcceptedAt    time.Time `json:"accepted_at"`
	Duplicate     bool      `json:"duplicate"`
}

func (e Event) Admission(duplicate bool) Admission {
	return Admission{
		Key:           e.Key,
		Reference:     e.Reference,
		Digest:        e.Digest,
		RouteRevision: e.RouteRevision,
		AcceptedAt:    e.AcceptedAt,
		Duplicate:     duplicate,
	}
}

func (e Event) PayloadDigest() (string, error) {
	_, digest, err := e.Body.Encode()
	return digest, err
}

func (e Event) Validate() error {
	if err := e.Key.Validate(); err != nil {
		return err
	}
	if err := identity.ValidateBoot(e.Boot); err != nil {
		return err
	}
	if e.Reference.EventID != e.Key.EventID() || e.Commit < 1 || e.RouteRevision < 1 || e.AcceptedAt.IsZero() {
		return fmt.Errorf("%w: event identity or metadata is inconsistent", identity.ErrInvalid)
	}
	digest, err := e.PayloadDigest()
	if err != nil {
		return err
	}
	if e.Digest != digest {
		return fmt.Errorf("%w: event digest differs from sample", identity.ErrInvalid)
	}
	return nil
}

type scanner interface {
	Scan(...any) error
}

func readEvent(row scanner) (Event, error) {
	var event Event
	var raw []byte
	err := row.Scan(&event.Commit, &event.Reference.EventID, &event.Tenant, &event.Source,
		&event.Epoch, &event.Sequence, &event.Boot, &raw, &event.Digest,
		&event.RouteRevision, &event.AcceptedAt)
	if err != nil {
		return Event{}, err
	}
	if err := json.Unmarshal(raw, &event.Body); err != nil {
		return Event{}, fmt.Errorf("decode stored sample for commit %d: %w", event.Commit, err)
	}
	return event, nil
}

func RawDigest(raw []byte) string {
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}

const primaryColumns = `
	a.commit_no,a.event_id,a.tenant,a.source,a.epoch,a.sequence,a.boot,
	a.payload,a.digest,a.route_revision,a.accepted_at`

const targetColumns = `
	p.commit_no,p.event_id,p.tenant,p.source,p.epoch,p.sequence,p.boot,
	p.body,p.digest,p.route_revision,p.accepted_at`
