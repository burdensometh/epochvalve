package ledger_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"epochvalve/internal/control"
	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
	"github.com/jackc/pgx/v5/pgxpool"
)

// These integration tests exercise the full park -> register -> claim flow
// against a real PostgreSQL. They are skipped unless EV_TEST_DATABASE points at
// a scratch database the test is allowed to reset.
func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	uri := os.Getenv("EV_TEST_DATABASE")
	if uri == "" {
		t.Skip("EV_TEST_DATABASE not set; skipping PostgreSQL integration test")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, uri)
	if err != nil {
		t.Fatalf("open pool: %v", err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, `DROP SCHEMA public CASCADE; CREATE SCHEMA public`); err != nil {
		t.Fatalf("reset schema: %v", err)
	}
	for _, schema := range []string{
		identity.Schema, ledger.PrimarySchema, control.Schema, ledger.RecoverySchema, ledger.UnclaimedSchema,
	} {
		if _, err := pool.Exec(ctx, schema); err != nil {
			t.Fatalf("apply schema: %v", err)
		}
	}
	return pool
}

func sample(reading int64) identity.Sample {
	return identity.Sample{
		Kind:       "pressure",
		ObservedAt: time.Date(2026, 11, 20, 11, 12, 13, 0, time.UTC),
		Reading:    reading,
		Units:      "pa",
		Tags:       map[string]string{"zone": "test"},
	}
}

func frame(source, boot string, sequence, reading int64) identity.Frame {
	return identity.Frame{
		Device:   identity.Device{Tenant: "synthetic", Source: source},
		Boot:     boot,
		Sequence: sequence,
		Body:     sample(reading),
	}
}

func mustRegister(t *testing.T, ctx context.Context, store *identity.Store, claim identity.Claim) identity.Registration {
	t.Helper()
	result, err := store.Register(ctx, claim)
	if err != nil {
		t.Fatalf("register %s/%s: %v", claim.Source, claim.Boot, err)
	}
	return result
}

// TestParkThenClaimLifecycle covers frames arriving before registration, exact
// resend idempotency, and admission into formal history once the boot is known.
func TestParkThenClaimLifecycle(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	primary := ledger.NewPrimary(pool)
	store := identity.NewStore(pool).WithClaimHook(primary.ClaimHook())
	device := identity.Device{Tenant: "synthetic", Source: "meter-a"}

	outcome, err := primary.Submit(ctx, []identity.Frame{frame("meter-a", "boot-x", 1, 100)})
	if err != nil {
		t.Fatalf("submit early frame: %v", err)
	}
	if !outcome.Held || len(outcome.HeldRows) != 1 || outcome.HeldRows[0].State != ledger.UnclaimedHeld {
		t.Fatalf("expected held frame, got %+v", outcome)
	}
	if watermark, _ := primary.Watermark(ctx); watermark != 0 {
		t.Fatalf("held frame moved the acceptance clock: %d", watermark)
	}

	outcome2, err := primary.Submit(ctx, []identity.Frame{frame("meter-a", "boot-x", 1, 100)})
	if err != nil {
		t.Fatalf("resend early frame: %v", err)
	}
	if !outcome2.Held || !outcome2.HeldRows[0].Duplicate ||
		outcome2.HeldRows[0].BatchID != outcome.HeldRows[0].BatchID {
		t.Fatalf("expected duplicate hold on same batch, got %+v", outcome2)
	}

	page, err := primary.Unclaimed(ctx, ledger.UnclaimedFilter{
		Device: device, State: ledger.UnclaimedHeld, Limit: 10,
	}, true)
	if err != nil || len(page.Batches) != 1 || len(page.Batches[0].Frames) != 1 {
		t.Fatalf("unclaimed inspection: %+v err=%v", page, err)
	}
	head, err := primary.Current(ctx, device)
	if err != nil {
		t.Fatalf("current head while held: %v", err)
	}
	if head.Event != nil || head.ActiveEpoch != 0 {
		t.Fatalf("held frame leaked into head: %+v", head)
	}
	missing, err := primary.EventByKey(ctx, identity.Key{Device: device, Epoch: 1, Sequence: 1})
	if !errors.Is(err, ledger.ErrEventMissing) {
		t.Fatalf("held frame leaked into formal history: %+v %v", missing, err)
	}

	reg := mustRegister(t, ctx, store, identity.Claim{
		Device: device, Boot: "boot-x", Previous: 0, Agent: "agent-a",
	})
	if reg.Claims == nil {
		t.Fatal("registration did not report a claim summary")
	}
	summary, ok := reg.Claims.(ledger.ClaimResult)
	if !ok || len(summary.AdmittedBatches) != 1 || len(summary.AdmittedBatches[0].Admitted) != 1 {
		t.Fatalf("unexpected claim summary: %+v", reg.Claims)
	}
	admitted := summary.AdmittedBatches[0].Admitted[0]
	if admitted.Commit != 1 || admitted.Epoch != 1 || admitted.Sequence != 1 {
		t.Fatalf("claimed frame has wrong identity: %+v", admitted)
	}

	if watermark, _ := primary.Watermark(ctx); watermark != 1 {
		t.Fatalf("clock did not advance to the claimed commit: %d", watermark)
	}
	head, _ = primary.Current(ctx, device)
	if head.Event == nil || head.Event.Commit != 1 {
		t.Fatalf("claimed frame did not become the head: %+v", head)
	}
	history, err := primary.History(ctx, ledger.HistoryRequest{Device: device, ThroughCommit: 1, Limit: 10})
	if err != nil || len(history.Events) != 1 || history.Events[0].Body.Reading != 100 {
		t.Fatalf("claimed frame missing from history: %+v err=%v", history, err)
	}

	page, _ = primary.Unclaimed(ctx, ledger.UnclaimedFilter{
		Device: device, State: ledger.UnclaimedAdmitted, Limit: 10,
	}, false)
	if len(page.Batches) != 1 || page.Batches[0].State != ledger.UnclaimedAdmitted ||
		page.Batches[0].AdmittedEpoch == nil || *page.Batches[0].AdmittedEpoch != 1 {
		t.Fatalf("batch not marked admitted: %+v", page)
	}
}

// TestTwoHeldBatchesReuseSequence proves two pending batches may share a
// sequence number; equal content dedupes rather than rejecting.
func TestTwoHeldBatchesReuseSequence(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	primary := ledger.NewPrimary(pool)
	store := identity.NewStore(pool).WithClaimHook(primary.ClaimHook())
	device := identity.Device{Tenant: "synthetic", Source: "meter-b"}

	batchOne := []identity.Frame{frame("meter-b", "boot-y", 7, 700), frame("meter-b", "boot-y", 8, 800)}
	batchTwo := []identity.Frame{frame("meter-b", "boot-y", 7, 700)}
	first, err := primary.Submit(ctx, batchOne)
	if err != nil || !first.Held {
		t.Fatalf("park batch one: %+v %v", first, err)
	}
	second, err := primary.Submit(ctx, batchTwo)
	if err != nil || !second.Held {
		t.Fatalf("park batch two: %+v %v", second, err)
	}

	mustRegister(t, ctx, store, identity.Claim{Device: device, Boot: "boot-y", Previous: 0, Agent: "agent-a"})

	summary := batchStates(t, ctx, primary, device)
	if len(summary[ledger.UnclaimedRejected]) != 0 {
		t.Fatalf("identical reuse should not reject: %+v", summary)
	}
	if watermark, _ := primary.Watermark(ctx); watermark != 2 {
		t.Fatalf("expected exactly two commits after dedupe, got %d", watermark)
	}
	event7, err := primary.EventByKey(ctx, identity.Key{Device: device, Epoch: 1, Sequence: 7})
	if err != nil || event7.Body.Reading != 700 {
		t.Fatalf("sequence 7 content wrong: %+v err=%v", event7, err)
	}
}

// TestConflictingBatchRejectedWholesale verifies that a content clash on one
// sequence rejects the entire batch while an independent batch still claims.
func TestConflictingBatchRejectedWholesale(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	primary := ledger.NewPrimary(pool)
	store := identity.NewStore(pool).WithClaimHook(primary.ClaimHook())
	device := identity.Device{Tenant: "synthetic", Source: "meter-c"}

	parkA, err := primary.Submit(ctx, []identity.Frame{
		frame("meter-c", "boot-z", 1, 11), frame("meter-c", "boot-z", 2, 22),
	})
	if err != nil || !parkA.Held {
		t.Fatalf("park A: %v", err)
	}
	parkB, err := primary.Submit(ctx, []identity.Frame{
		frame("meter-c", "boot-z", 1, 999), frame("meter-c", "boot-z", 3, 33),
	})
	if err != nil || !parkB.Held {
		t.Fatalf("park B: %v", err)
	}
	mustRegister(t, ctx, store, identity.Claim{Device: device, Boot: "boot-z", Previous: 0, Agent: "agent-a"})

	states := batchStates(t, ctx, primary, device)
	if !contains(states[ledger.UnclaimedAdmitted], parkA.HeldRows[0].BatchID) {
		t.Fatalf("batch A should be admitted: %+v", states)
	}
	if !contains(states[ledger.UnclaimedRejected], parkB.HeldRows[0].BatchID) {
		t.Fatalf("conflicting batch B should be rejected wholesale: %+v", states)
	}

	if watermark, _ := primary.Watermark(ctx); watermark != 2 {
		t.Fatalf("rejected batch leaked commits, watermark=%d", watermark)
	}
	if _, err := primary.EventByKey(ctx, identity.Key{Device: device, Epoch: 1, Sequence: 3}); !errors.Is(err, ledger.ErrEventMissing) {
		t.Fatalf("rejected batch frame 3 entered history: %v", err)
	}
	event1, _ := primary.EventByKey(ctx, identity.Key{Device: device, Epoch: 1, Sequence: 1})
	if event1.Body.Reading != 11 {
		t.Fatalf("conflicting content overwrote accepted frame: %d", event1.Body.Reading)
	}
}

// TestCrossEpochSequenceReuse makes sure the same sequence in a later epoch is
// a distinct event key and admits rather than conflicting.
func TestCrossEpochSequenceReuse(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	primary := ledger.NewPrimary(pool)
	store := identity.NewStore(pool).WithClaimHook(primary.ClaimHook())
	device := identity.Device{Tenant: "synthetic", Source: "meter-d"}

	mustRegister(t, ctx, store, identity.Claim{Device: device, Boot: "boot-1", Previous: 0, Agent: "a"})
	if _, err := primary.Submit(ctx, []identity.Frame{frame("meter-d", "boot-1", 5, 50)}); err != nil {
		t.Fatalf("accept direct frame: %v", err)
	}

	parked, err := primary.Submit(ctx, []identity.Frame{frame("meter-d", "boot-2", 5, 51)})
	if err != nil || !parked.Held {
		t.Fatalf("park future-epoch frame: %+v %v", parked, err)
	}
	mustRegister(t, ctx, store, identity.Claim{Device: device, Boot: "boot-2", Previous: 1, Agent: "a"})

	event, err := primary.EventByKey(ctx, identity.Key{Device: device, Epoch: 2, Sequence: 5})
	if err != nil || event.Body.Reading != 51 {
		t.Fatalf("cross-epoch reuse should admit: %+v err=%v", event, err)
	}
}

// TestMixedBatchKeepsNotFound confirms a batch mixing a registered and an
// unknown boot is not parked and still surfaces not-found.
func TestMixedBatchKeepsNotFound(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	primary := ledger.NewPrimary(pool)
	store := identity.NewStore(pool).WithClaimHook(primary.ClaimHook())
	device := identity.Device{Tenant: "synthetic", Source: "meter-e"}
	mustRegister(t, ctx, store, identity.Claim{Device: device, Boot: "known", Previous: 0, Agent: "a"})

	_, err := primary.Submit(ctx, []identity.Frame{
		frame("meter-e", "known", 1, 1),
		frame("meter-e", "unknown", 2, 2),
	})
	if !errors.Is(err, identity.ErrBoot) {
		t.Fatalf("mixed batch should keep not-found semantics, got %v", err)
	}
	page, _ := primary.Unclaimed(ctx, ledger.UnclaimedFilter{Device: device, Limit: 10}, false)
	if len(page.Batches) != 0 {
		t.Fatalf("mixed batch must not be parked: %+v", page)
	}
}

func batchStates(t *testing.T, ctx context.Context, primary *ledger.Primary, device identity.Device) map[string][]int64 {
	t.Helper()
	page, err := primary.Unclaimed(ctx, ledger.UnclaimedFilter{Device: device, Limit: 50}, false)
	if err != nil {
		t.Fatalf("read batches: %v", err)
	}
	result := map[string][]int64{}
	for _, b := range page.Batches {
		result[b.State] = append(result[b.State], b.BatchID)
	}
	return result
}

func contains(ids []int64, want int64) bool {
	for _, id := range ids {
		if id == want {
			return true
		}
	}
	return false
}
