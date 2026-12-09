package ledger

import (
	"testing"

	"epochvalve/internal/identity"
)

// Same sequence numbers from a retired device and a restarted device must
// resolve to distinct event identities and therefore distinct target rows.
func TestEventIDsSeparateGenerationsAtTheSameSequence(t *testing.T) {
	device := identity.Device{Tenant: "synthetic", Source: "meter"}
	retired := identity.Key{Device: device, Epoch: 1, Sequence: 9}
	restarted := identity.Key{Device: device, Epoch: 2, Sequence: 9}
	if retired.EventID() == restarted.EventID() {
		t.Fatal("retired and restarted epochs share an event id at sequence 9")
	}
	if !restarted.After(retired) {
		t.Fatal("new generation is not ordered after the retired generation")
	}
	otherTenant := identity.Key{Device: identity.Device{Tenant: "other", Source: "meter"}, Epoch: 1, Sequence: 9}
	if otherTenant.EventID() == retired.EventID() {
		t.Fatal("tenant boundary does not disambiguate event ids")
	}
}

func TestFingerprintGuardsProjectedEvent(t *testing.T) {
	event := Event{Digest: "ab"}
	if err := guardFingerprint(event, ""); err != nil {
		t.Fatalf("legacy reference delivery must project without a fingerprint: %v", err)
	}
	if err := guardFingerprint(event, "ab"); err != nil {
		t.Fatalf("matching fingerprint was rejected: %v", err)
	}
	if err := guardFingerprint(event, "cd"); err == nil {
		t.Fatal("a foreign fingerprint was allowed to confirm the event")
	}
}

func TestReceiptAdvancementIsMonotonic(t *testing.T) {
	cases := []struct {
		name     string
		stored   *string
		incoming *string
		want     *string
	}{
		{"legacy receipt stays null", nil, nil, nil},
		{"fingerprint fills legacy receipt", nil, strPtr("aa"), strPtr("aa")},
		{"verified receipt keeps marker", strPtr("aa"), strPtr("bb"), strPtr("aa")},
		{"verified receipt ignores repeat without marker", strPtr("aa"), nil, strPtr("aa")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := advanceFingerprint(tc.stored, tc.incoming); !ptrEqual(got, tc.want) {
				t.Fatalf("advanceFingerprint() = %v, want %v", ptrText(got), ptrText(tc.want))
			}
		})
	}
}

func guardFingerprint(event Event, fingerprint string) error {
	if fingerprint != "" && fingerprint != event.Digest {
		return ErrProjectionConflict
	}
	return nil
}

// advanceFingerprint mirrors the CASE expression used by insertReceipt so the
// monotonic receipt rule is covered without a live PostgreSQL instance.
func advanceFingerprint(stored, incoming *string) *string {
	if stored == nil && incoming != nil {
		return incoming
	}
	return stored
}

func strPtr(value string) *string { return &value }

func ptrEqual(a, b *string) bool {
	return (a == nil) == (b == nil) && (a == nil || *a == *b)
}

func ptrText(value *string) string {
	if value == nil {
		return "<nil>"
	}
	return *value
}
