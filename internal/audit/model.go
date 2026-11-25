package audit

import (
	"time"

	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
)

const (
	AuthorityGap             = "authority_gap"
	AuthorityInvalid         = "authority_content_invalid"
	LegacyMissing            = "legacy_missing"
	LegacyMismatch           = "legacy_mismatch"
	OrphanLegacy             = "orphan_legacy"
	AwaitingProjection       = "awaiting_projection"
	UnconfirmedPublish       = "published_without_projection"
	ProjectionWithoutReceipt = "projection_without_receipt"
	TargetMismatch           = "target_mismatch"
	ReceiptMismatch          = "receipt_mismatch"
	ReceiptWithoutProjection = "receipt_without_projection"
	OrphanProjection         = "orphan_projection"
	OrphanReceipt            = "orphan_receipt"
)

type Window struct {
	After   int64 `json:"after"`
	Through int64 `json:"through"`
}

type Request struct {
	After           int64
	Through         *int64
	ScanLimit       int
	DifferenceLimit int
}

type Difference struct {
	Commit         int64  `json:"commit"`
	Kind           string `json:"kind"`
	ExpectedID     string `json:"expected_id,omitempty"`
	ActualID       string `json:"actual_id,omitempty"`
	ExpectedDigest string `json:"expected_digest,omitempty"`
	ActualDigest   string `json:"actual_digest,omitempty"`
	Detail         string `json:"detail,omitempty"`
}

type Report struct {
	Requested        Window         `json:"requested"`
	Scanned          Window         `json:"scanned"`
	PrimaryWatermark int64          `json:"primary_watermark"`
	Matched          int            `json:"matched"`
	Expected         int            `json:"expected"`
	LegacyRows       int            `json:"legacy_rows"`
	TargetRows       int            `json:"target_rows"`
	ReceiptRows      int            `json:"receipt_rows"`
	Counts           map[string]int `json:"counts"`
	Differences      []Difference   `json:"differences"`
	Omitted          int            `json:"omitted_differences"`
	NextAfter        *int64         `json:"next_after,omitempty"`
}

func (r *Report) add(d Difference, limit int) {
	r.Counts[d.Kind]++
	if len(r.Differences) == limit {
		r.Omitted++
		return
	}
	r.Differences = append(r.Differences, d)
}

type physical struct {
	Key          identity.Key
	Ref          ledger.Reference
	Boot         string
	Digest       string
	StoredDigest string
	Revision     int64
	ReceivedAt   time.Time
	Invalid      string
}

type primaryRow struct {
	Event  physical
	Legacy *physical
	Outbox string
}

type HeadReading struct {
	ActiveEpoch       int64             `json:"active_epoch"`
	AuthorityExpected *ledger.Reference `json:"authority_expected"`
	AuthorityPointer  *ledger.Reference `json:"authority_pointer"`
	LegacyMaximum     *ledger.Reference `json:"legacy_maximum"`
	TargetMaximum     *ledger.Reference `json:"target_maximum"`
	TargetPointer     *ledger.Reference `json:"target_pointer"`
	Flags             []string          `json:"flags"`
}

func equalRef(a, b *ledger.Reference) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
