package control

import (
	"reflect"
	"testing"

	"epochvalve/internal/ledger"
)

func TestCoverageRequiresSameKeysAndNoGaps(t *testing.T) {
	result := Coverage{Fence: 3, CheckedThrough: 3}
	expected := []ledger.Reference{{Commit: 1, EventID: "a"}, {Commit: 2, EventID: "b"}, {Commit: 3, EventID: "c"}}
	observed := []ledger.Reference{{Commit: 1, EventID: "a"}, {Commit: 3, EventID: "b"}}
	compareReceipts(&result, expected, observed)
	if result.Complete() || result.Matched != 1 || result.Missing != 1 || result.WrongIdentity != 1 ||
		!reflect.DeepEqual(result.FirstFailures, []int64{2, 3}) {
		t.Fatalf("unexpected coverage: %+v", result)
	}
}
