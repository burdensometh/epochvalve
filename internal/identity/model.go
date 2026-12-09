package identity

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

var (
	ErrInvalid      = errors.New("invalid identity or frame")
	ErrDevice       = errors.New("device not found")
	ErrBoot         = errors.New("boot not registered")
	ErrPrecondition = errors.New("epoch precondition failed")
	ErrConflict     = errors.New("event identity already has different content")
)

const (
	MaxBodyBytes = 4096
	MaxTagCount  = 12
	MaxBatch     = 50
)

var (
	namePattern = regexp.MustCompile("^[a-z0-9][a-z0-9._-]{0,62}$")
	bootPattern = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9._-]{0,95}$")
	kindPattern = regexp.MustCompile("^[a-z][a-z0-9_-]{0,31}$")
)

type Device struct {
	Tenant string `json:"tenant"`
	Source string `json:"source"`
}

func (d Device) Validate() error {
	if !namePattern.MatchString(d.Tenant) || !namePattern.MatchString(d.Source) {
		return fmt.Errorf("%w: tenant and source must use lowercase device names", ErrInvalid)
	}
	return nil
}

func (d Device) String() string {
	return d.Tenant + "/" + d.Source
}

type Claim struct {
	Device
	Boot     string `json:"boot"`
	Previous int64  `json:"previous_epoch"`
	Agent    string `json:"agent"`
}

func ValidateBoot(boot string) error {
	if !bootPattern.MatchString(boot) {
		return fmt.Errorf("%w: malformed boot token", ErrInvalid)
	}
	return nil
}

func (c Claim) Validate() error {
	if err := c.Device.Validate(); err != nil {
		return err
	}
	if err := ValidateBoot(c.Boot); err != nil {
		return err
	}
	if c.Previous < 0 || !namePattern.MatchString(c.Agent) {
		return fmt.Errorf("%w: malformed previous epoch or agent", ErrInvalid)
	}
	return nil
}

type Epoch struct {
	Device
	Boot         string     `json:"boot"`
	Number       int64      `json:"epoch"`
	Previous     int64      `json:"previous_epoch"`
	Agent        string     `json:"agent"`
	RegisteredAt time.Time  `json:"registered_at"`
	RetiredAt    *time.Time `json:"retired_at,omitempty"`
}

type Registration struct {
	Epoch
	ActiveEpoch int64 `json:"active_epoch"`
	Created     bool  `json:"created"`

	// Claims is populated only when a claim hook resolved pending batches
	// during the registration transaction. It carries a ledger.ClaimResult.
	Claims any `json:"claims,omitempty"`
}

type State struct {
	Device
	ActiveEpoch int64     `json:"active_epoch"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type Frame struct {
	Device
	Boot     string `json:"boot"`
	Sequence int64  `json:"sequence"`
	Body     Sample `json:"body"`
}

type Sample struct {
	Kind       string            `json:"kind"`
	ObservedAt time.Time         `json:"observed_at"`
	Reading    int64             `json:"reading"`
	Units      string            `json:"units"`
	Tags       map[string]string `json:"tags,omitempty"`
	Message    string            `json:"message,omitempty"`
}

func (s Sample) Normalized() Sample {
	s.ObservedAt = s.ObservedAt.UTC()
	if len(s.Tags) == 0 {
		s.Tags = nil
	}
	return s
}

func (s Sample) Validate() error {
	if !kindPattern.MatchString(s.Kind) || !kindPattern.MatchString(s.Units) {
		return fmt.Errorf("%w: malformed kind or units", ErrInvalid)
	}
	if s.ObservedAt.Year() < 2000 || s.ObservedAt.Year() > 2200 {
		return fmt.Errorf("%w: observed time outside supported range", ErrInvalid)
	}
	if len(s.Tags) > MaxTagCount || len(s.Message) > 1024 || !utf8.ValidString(s.Message) {
		return fmt.Errorf("%w: sample message or tags exceed limits", ErrInvalid)
	}
	for key, value := range s.Tags {
		if !kindPattern.MatchString(key) || !utf8.ValidString(value) || len(value) > 96 {
			return fmt.Errorf("%w: invalid tag name or value", ErrInvalid)
		}
		if strings.ContainsRune(value, 0) {
			return fmt.Errorf("%w: tag contains a zero byte", ErrInvalid)
		}
	}
	if strings.ContainsRune(s.Message, 0) {
		return fmt.Errorf("%w: message contains a zero byte", ErrInvalid)
	}
	return nil
}

func (s Sample) Encode() ([]byte, string, error) {
	s = s.Normalized()
	if err := s.Validate(); err != nil {
		return nil, "", err
	}
	body, err := json.Marshal(s)
	if err != nil {
		return nil, "", fmt.Errorf("encode sample: %w", err)
	}
	if len(body) > MaxBodyBytes {
		return nil, "", fmt.Errorf("%w: encoded sample exceeds limit", ErrInvalid)
	}
	digest := sha256.Sum256(body)
	return body, hex.EncodeToString(digest[:]), nil
}

func (f Frame) Validate() error {
	if err := f.Device.Validate(); err != nil {
		return err
	}
	if err := ValidateBoot(f.Boot); err != nil {
		return err
	}
	if f.Sequence < 0 {
		return fmt.Errorf("%w: sequence must be nonnegative", ErrInvalid)
	}
	_, _, err := f.Body.Encode()
	return err
}

type Key struct {
	Device
	Epoch    int64 `json:"epoch"`
	Sequence int64 `json:"sequence"`
}

func (k Key) Validate() error {
	if err := k.Device.Validate(); err != nil {
		return err
	}
	if k.Epoch < 1 || k.Sequence < 0 {
		return fmt.Errorf("%w: invalid epoch or sequence", ErrInvalid)
	}
	return nil
}

func (k Key) EventID() string {
	raw := fmt.Sprintf("%s/%s/%d/%d", k.Tenant, k.Source, k.Epoch, k.Sequence)
	return "ev1_" + base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func (k Key) After(other Key) bool {
	return k.Epoch > other.Epoch || k.Epoch == other.Epoch && k.Sequence > other.Sequence
}

func CompareDevices(a, b Device) int {
	if cmp := strings.Compare(a.Tenant, b.Tenant); cmp != 0 {
		return cmp
	}
	return strings.Compare(a.Source, b.Source)
}
