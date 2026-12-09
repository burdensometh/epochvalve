package backfill

import (
	"regexp"
	"testing"
	"time"

	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
)

func testKey(seq int64) identity.Key {
	return identity.Key{
		Device:   identity.Device{Tenant: "drill", Source: "press-line"},
		Epoch:    1,
		Sequence: seq,
	}
}

func testCandidate(seq, commit int64, digest string) candidate {
	key := testKey(seq)
	return candidate{
		Ref:        ledger.Reference{Commit: commit, EventID: key.EventID()},
		Key:        key,
		Boot:       "boot-a",
		Digest:     digest,
		Revision:   1,
		AcceptedAt: time.Date(2026, 11, 20, 11, 12, 13, 123456789, time.UTC),
	}
}

func TestDefaultIDIsStableAndValid(t *testing.T) {
	first := DefaultID(0, 11, "drill", "press-line")
	second := DefaultID(0, 11, "drill", "press-line")
	if first != second {
		t.Fatalf("default id not deterministic: %q vs %q", first, second)
	}
	pattern := regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{0,63}$`)
	if !pattern.MatchString(first) {
		t.Fatalf("default id %q does not match request id pattern", first)
	}
	long := DefaultID(0, 4096, "a-very-long-tenant-name-that-exceeds-the-limit-0123456789",
		"a-very-long-source-name-that-also-exceeds-the-limit-0123456789")
	if len(long) > 63 || !pattern.MatchString(long) {
		t.Fatalf("long scope id invalid: %q len=%d", long, len(long))
	}
	if ScopeDigest(0, 11, "drill", "press-line") != ScopeDigest(0, 11, "drill", "press-line") {
		t.Fatal("scope digest not stable")
	}
	if ScopeDigest(0, 11, "drill", "press-line") == ScopeDigest(0, 12, "drill", "press-line") {
		t.Fatal("scope digest must cover the window")
	}
}

func TestClassifyMissingRestoresFullFact(t *testing.T) {
	c := testCandidate(3, 3, "aaa")
	d := classify(c, nil, nil, nil)
	if d.Outcome != OutcomeRestored {
		t.Fatalf("expected restored, got %s (%s)", d.Outcome, d.Detail)
	}
	want := map[string]bool{PartAdmissions: false, PartLegacyFrames: false, PartHead: false}
	for _, p := range d.RestoredParts {
		if _, ok := want[p]; !ok {
			t.Fatalf("unexpected restored part %q", p)
		}
		want[p] = true
	}
	for p, seen := range want {
		if !seen {
			t.Fatalf("missing restored part %s", p)
		}
	}
}

func TestClassifyMatched(t *testing.T) {
	c := testCandidate(3, 3, "digest-ok")
	adm := &primaryAdmission{
		Commit: 3, EventID: c.Ref.EventID, Key: c.Key, Boot: c.Boot,
		Digest: "digest-ok", ContentDigest: "digest-ok", Revision: 1, AcceptedAt: c.AcceptedAt,
	}
	leg := &primaryLegacy{Commit: 3, EventID: c.Ref.EventID, Key: c.Key, Fingerprint: "digest-ok"}
	d := classify(c, adm, leg, nil)
	if d.Outcome != OutcomeAlreadyMatched {
		t.Fatalf("expected already_matched, got %s (%s)", d.Outcome, d.Detail)
	}
}

func TestClassifySameIdentityDifferentAdmissionContentConflicts(t *testing.T) {
	c := testCandidate(5, 5, "confirmed-digest")
	adm := &primaryAdmission{
		Commit: 5, EventID: c.Ref.EventID, Key: c.Key, Boot: c.Boot,
		Digest: "planted-divergent-digest", ContentDigest: "planted-divergent-digest",
		Revision: 1, AcceptedAt: c.AcceptedAt,
	}
	leg := &primaryLegacy{Commit: 5, EventID: c.Ref.EventID, Key: c.Key, Fingerprint: "planted-divergent-digest"}
	d := classify(c, adm, leg, nil)
	if d.Outcome != OutcomeConflict {
		t.Fatalf("expected conflict, got %s", d.Outcome)
	}
	if d.ExistingDigest != "planted-divergent-digest" {
		t.Fatalf("conflict should carry existing digest, got %q", d.ExistingDigest)
	}
}

func TestClassifyDivergentLegacyFrameConflictsAndPreserves(t *testing.T) {
	c := testCandidate(5, 5, "confirmed-digest")
	adm := &primaryAdmission{
		Commit: 5, EventID: c.Ref.EventID, Key: c.Key, Boot: c.Boot,
		Digest: "confirmed-digest", ContentDigest: "confirmed-digest", Revision: 1, AcceptedAt: c.AcceptedAt,
	}
	leg := &primaryLegacy{Commit: 5, EventID: c.Ref.EventID, Key: c.Key, Fingerprint: "legacy-divergent"}
	d := classify(c, adm, leg, nil)
	if d.Outcome != OutcomeConflict {
		t.Fatalf("expected conflict for divergent legacy frame, got %s (%s)", d.Outcome, d.Detail)
	}
}

func TestClassifyMissingLegacyFrameRebuildsOnlyPhysicalRow(t *testing.T) {
	c := testCandidate(4, 4, "confirmed-digest")
	adm := &primaryAdmission{
		Commit: 4, EventID: c.Ref.EventID, Key: c.Key, Boot: c.Boot,
		Digest: "confirmed-digest", ContentDigest: "confirmed-digest", Revision: 1, AcceptedAt: c.AcceptedAt,
	}
	d := classify(c, adm, nil, nil)
	if d.Outcome != OutcomeRestored {
		t.Fatalf("expected restored, got %s", d.Outcome)
	}
	if len(d.RestoredParts) != 2 || d.RestoredParts[0] != PartLegacyFrames || d.RestoredParts[1] != PartHead {
		t.Fatalf("unexpected parts: %v", d.RestoredParts)
	}
}

func TestClassifyCommitOccupiedByOtherIdentityConflicts(t *testing.T) {
	c := testCandidate(7, 7, "d")
	owner := &primaryAdmission{Commit: 7, EventID: "ev1_other"}
	d := classify(c, nil, nil, owner)
	if d.Outcome != OutcomeConflict {
		t.Fatalf("expected conflict on commit collision, got %s", d.Outcome)
	}
}

func TestInputValidation(t *testing.T) {
	cases := []struct {
		name    string
		input   Input
		wantErr bool
	}{
		{"valid plan", Input{ID: "x", After: 0, Through: 10, Apply: false}, false},
		{"valid default id plan", Input{After: 1, Through: 10, Apply: false}, false},
		{"apply needs reason", Input{ID: "x", After: 0, Through: 10, Apply: true}, true},
		{"apply with reason", Input{ID: "x", After: 0, Through: 10, Reason: "repair", Apply: true}, false},
		{"inverted window", Input{ID: "x", After: 10, Through: 5}, true},
		{"window too large", Input{ID: "x", After: 0, Through: MaxWindow + 1}, true},
		{"filter half set", Input{ID: "x", Tenant: "drill"}, true},
		{"bad tenant", Input{ID: "x", Tenant: "Bad Tenant", Source: "s"}, true},
		{"bad id", Input{ID: "BAD ID!"}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.input.Validate()
			if (err != nil) != tc.wantErr {
				t.Fatalf("Validate() error=%v wantErr=%v", err, tc.wantErr)
			}
		})
	}
}

func TestCountAndConflictExtraction(t *testing.T) {
	items := []ItemReport{
		{Commit: 1, Outcome: OutcomeRestored},
		{Commit: 2, Outcome: OutcomeAlreadyMatched},
		{Commit: 3, Outcome: OutcomeConflict},
		{Commit: 4, Outcome: OutcomeConflict},
	}
	counts := countOutcomes(items)
	if counts[OutcomeRestored] != 1 || counts[OutcomeAlreadyMatched] != 1 || counts[OutcomeConflict] != 2 {
		t.Fatalf("unexpected counts: %+v", counts)
	}
	if len(conflictItems(items)) != 2 {
		t.Fatal("expected two conflicts")
	}
}
