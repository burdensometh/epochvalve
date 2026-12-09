package gateway

import (
	"context"
	"errors"
	"testing"

	"epochvalve/internal/control"
	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
)

func int64Ptr(v int64) *int64 { return &v }

func TestHistoryConfirmationClampsToBoundary(t *testing.T) {
	b := ledger.CutoverBoundary{Fence: 12, RouteRevision: 2, ChangeID: "cut"}

	cases := []struct {
		name          string
		after         int64
		requested     *int64
		wantState     string
		wantEffective int64
		wantBeyond    bool
		wantWithin    bool
	}{
		{name: "default to fence", after: 0, requested: nil, wantState: confirmationHistoryServed, wantEffective: 12, wantBeyond: false, wantWithin: true},
		{name: "within boundary", after: 3, requested: int64Ptr(9), wantState: confirmationHistoryServed, wantEffective: 9, wantBeyond: false, wantWithin: true},
		{name: "request extends beyond", after: 0, requested: int64Ptr(20), wantState: confirmationHistoryExtends, wantEffective: 12, wantBeyond: true, wantWithin: true},
		{name: "exactly fence", after: 10, requested: int64Ptr(12), wantState: confirmationHistoryServed, wantEffective: 12, wantBeyond: false, wantWithin: true},
		{name: "window entirely beyond", after: 12, requested: int64Ptr(20), wantState: confirmationHistoryBeyondWindow, wantEffective: 12, wantBeyond: true, wantWithin: false},
		{name: "after equals fence with default", after: 12, requested: nil, wantState: confirmationHistoryBeyondWindow, wantEffective: 12, wantBeyond: true, wantWithin: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			state, effective, beyond, within := historyConfirmation(b, tc.requested, tc.after)
			if state != tc.wantState || effective != tc.wantEffective || beyond != tc.wantBeyond || within != tc.wantWithin {
				t.Fatalf("got state=%s effective=%d beyond=%v within=%v; want state=%s effective=%d beyond=%v within=%v",
					state, effective, beyond, within, tc.wantState, tc.wantEffective, tc.wantBeyond, tc.wantWithin)
			}
			msg := historyConfirmationMessage(state, b, tc.requested, tc.after)
			if msg == "" {
				t.Fatal("confirmation message must be non-empty")
			}
		})
	}
}

func TestIsPrimaryOutageClassifiesDomainErrors(t *testing.T) {
	outages := []error{
		errors.New("dial tcp 127.0.0.1:5432: connect: connection refused"),
		context.DeadlineExceeded,
	}
	for _, err := range outages {
		if !isPrimaryOutage(err) {
			t.Errorf("expected %v to classify as primary outage", err)
		}
	}
	domain := []error{
		identity.ErrInvalid,
		identity.ErrDevice,
		identity.ErrBoot,
		identity.ErrConflict,
		identity.ErrPrecondition,
		ledger.ErrEventMissing,
		control.ErrChangeMissing,
		control.ErrRoutingPrecondition,
		control.ErrNotCaughtUp,
		wrap(identity.ErrDevice, "read device state"),
		wrap(ledger.ErrEventMissing, "read event"),
	}
	for _, err := range domain {
		if isPrimaryOutage(err) {
			t.Errorf("expected domain error %v NOT to classify as outage", err)
		}
	}
	if isPrimaryOutage(nil) {
		t.Error("nil error is not an outage")
	}
}

func TestBoundaryUnconfirmedMapsAsConflict(t *testing.T) {
	err := wrap(ErrBoundaryUnconfirmed, "wrap")
	if !errors.Is(err, ErrBoundaryUnconfirmed) {
		t.Fatal("sentinel must remain discoverable through wrapping")
	}
}

func wrap(target error, msg string) error {
	return &wrapError{target: target, msg: msg}
}

type wrapError struct {
	target error
	msg    string
}

func (e *wrapError) Error() string { return e.msg + ": " + e.target.Error() }
func (e *wrapError) Unwrap() error { return e.target }
