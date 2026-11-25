package identity

import (
	"testing"
	"time"
)

func TestEventKeysDisambiguateEpochAndTenant(t *testing.T) {
	keys := []Key{
		{Device: Device{Tenant: "ab", Source: "c"}, Epoch: 1, Sequence: 9},
		{Device: Device{Tenant: "a", Source: "bc"}, Epoch: 1, Sequence: 9},
		{Device: Device{Tenant: "a", Source: "bc"}, Epoch: 2, Sequence: 9},
	}
	seen := make(map[string]bool)
	for _, key := range keys {
		if err := key.Validate(); err != nil {
			t.Fatal(err)
		}
		if seen[key.EventID()] {
			t.Fatalf("event key collision for %+v", key)
		}
		seen[key.EventID()] = true
	}
	if keys[1].After(keys[2]) || !keys[2].After(keys[1]) {
		t.Fatal("generation ordering is not monotonic")
	}
}

func TestSampleDigestIgnoresTimezoneAndMapOrder(t *testing.T) {
	instant := time.Date(2026, 11, 26, 11, 15, 2, 123456789, time.UTC)
	sample := Sample{Kind: "pressure", ObservedAt: instant, Reading: 41, Units: "pa", Tags: map[string]string{"a": "1", "b": "2"}}
	_, first, err := sample.Encode()
	if err != nil {
		t.Fatal(err)
	}
	sample.ObservedAt = instant.In(time.FixedZone("east", 8*3600))
	sample.Tags = map[string]string{"b": "2", "a": "1"}
	_, second, err := sample.Encode()
	if err != nil || first != second {
		t.Fatalf("equivalent samples returned %s and %s: %v", first, second, err)
	}
	sample.Reading++
	_, third, err := sample.Encode()
	if err != nil || third == second {
		t.Fatalf("different samples returned same fingerprints: %v", err)
	}
}
