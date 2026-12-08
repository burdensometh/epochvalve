package control

import (
	"reflect"
	"testing"

	"epochvalve/internal/ledger"
)

func evidence(commit int64, id, digest string) ledger.Evidence {
	return ledger.Evidence{Reference: ledger.Reference{Commit: commit, EventID: id}, Digest: digest}
}

func TestCoverageRequiresSameKeysAndNoGaps(t *testing.T) {
	result := Coverage{Fence: 3, CheckedThrough: 3, FirstFailures: []int64{}, Failures: []CoverageFailure{}}
	expected := []ledger.Evidence{
		evidence(1, "a", "da"), evidence(2, "b", "db"), evidence(3, "c", "dc"),
	}
	receipts := []ledger.Evidence{evidence(1, "a", "da"), evidence(3, "b", "db")}
	frames := []ledger.Evidence{evidence(1, "a", "da"), evidence(3, "b", "db")}
	compareCoverage(&result, expected, receipts, frames)
	if result.Complete() || result.Matched != 1 || result.Missing != 1 || result.WrongIdentity != 1 ||
		result.ContentMismatch != 0 ||
		!reflect.DeepEqual(result.FirstFailures, []int64{2, 3}) {
		t.Fatalf("unexpected coverage: %+v", result)
	}
	if len(result.Failures) != 2 || result.Failures[0].Kind != FailureMissing ||
		result.Failures[1].Kind != FailureWrongIdentity ||
		result.Failures[1].ExpectedID != "c" || result.Failures[1].ActualID != "b" {
		t.Fatalf("unexpected failure evidence: %+v", result.Failures)
	}
}

func TestCoverageRejectsMatchingKeyAndReceiptWithDifferentContent(t *testing.T) {
	result := Coverage{Fence: 2, CheckedThrough: 2, FirstFailures: []int64{}, Failures: []CoverageFailure{}}
	expected := []ledger.Evidence{
		evidence(1, "a", "authority-digest-a"),
		evidence(2, "b", "authority-digest-b"),
	}
	// Receipts and frame keys match the authority, but commit 2 stores a wrong value.
	receipts := []ledger.Evidence{
		evidence(1, "a", "authority-digest-a"),
		evidence(2, "b", "corrupt-digest-b"),
	}
	frames := []ledger.Evidence{
		evidence(1, "a", "authority-digest-a"),
		evidence(2, "b", "corrupt-digest-b"),
	}
	compareCoverage(&result, expected, receipts, frames)
	if result.Complete() {
		t.Fatalf("corrupt target content must keep coverage incomplete: %+v", result)
	}
	if result.Matched != 1 || result.Missing != 0 || result.WrongIdentity != 0 || result.ContentMismatch != 1 {
		t.Fatalf("unexpected coverage counters: %+v", result)
	}
	if !reflect.DeepEqual(result.FirstFailures, []int64{2}) || len(result.Failures) != 1 {
		t.Fatalf("unexpected failure list: %+v", result)
	}
	failure := result.Failures[0]
	if failure.Kind != FailureContentMismatch || failure.Commit != 2 || failure.EventID != "b" ||
		failure.ExpectedDigest != "authority-digest-b" || failure.ActualDigest != "corrupt-digest-b" ||
		failure.ActualID != "b" {
		t.Fatalf("failure must point at the original acceptance and both digests: %+v", failure)
	}
}

func TestCoverageMatchesWhenAllDigitsAgree(t *testing.T) {
	result := Coverage{Fence: 2, CheckedThrough: 2, FirstFailures: []int64{}, Failures: []CoverageFailure{}}
	expected := []ledger.Evidence{evidence(1, "a", "d1"), evidence(2, "b", "d2")}
	receipts := []ledger.Evidence{evidence(1, "a", "d1"), evidence(2, "b", "d2")}
	frames := []ledger.Evidence{evidence(1, "a", "d1"), evidence(2, "b", "d2")}
	compareCoverage(&result, expected, receipts, frames)
	if !result.Complete() || result.Matched != 2 || result.Missing != 0 ||
		result.WrongIdentity != 0 || result.ContentMismatch != 0 || len(result.Failures) != 0 {
		t.Fatalf("expected a complete coverage report, got %+v", result)
	}
}

func TestCoverageTreatsReceiptWithoutProjectionAsMissing(t *testing.T) {
	result := Coverage{Fence: 1, CheckedThrough: 1, FirstFailures: []int64{}, Failures: []CoverageFailure{}}
	expected := []ledger.Evidence{evidence(1, "a", "d1")}
	receipts := []ledger.Evidence{evidence(1, "a", "d1")}
	compareCoverage(&result, expected, receipts, nil)
	if result.Complete() || result.Missing != 1 || len(result.Failures) != 1 ||
		result.Failures[0].Kind != FailureMissing {
		t.Fatalf("receipt without a projected frame cannot be content-verified: %+v", result)
	}
}
