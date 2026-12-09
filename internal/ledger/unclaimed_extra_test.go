package ledger_test

import (
	"context"
	"testing"

	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
)

// TestBatchWaitsForAllBoots proves an atomic batch naming two boots stays held
// until every boot it references is registered, and only then claims whole.
func TestBatchWaitsForAllBoots(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	primary := ledger.NewPrimary(pool)
	store := identity.NewStore(pool).WithClaimHook(primary.ClaimHook())
	device := identity.Device{Tenant: "synthetic", Source: "meter-multi"}

	parked, err := primary.Submit(ctx, []identity.Frame{
		frame("meter-multi", "boot-a", 1, 1),
		frame("meter-multi", "boot-b", 2, 2),
	})
	if err != nil || !parked.Held {
		t.Fatalf("park multi-boot batch: %+v %v", parked, err)
	}
	batchID := parked.HeldRows[0].BatchID

	// Registering only boot-a leaves the batch held because boot-b is unknown.
	mustRegister(t, ctx, store, identity.Claim{Device: device, Boot: "boot-a", Previous: 0, Agent: "a"})
	page, err := primary.Unclaimed(ctx, ledger.UnclaimedFilter{
		Device: device, State: ledger.UnclaimedHeld, Limit: 10,
	}, false)
	if err != nil || len(page.Batches) != 1 || page.Batches[0].BatchID != batchID {
		t.Fatalf("batch should stay held until all boots register: %+v err=%v", page, err)
	}
	if wm, _ := primary.Watermark(ctx); wm != 0 {
		t.Fatalf("partial registration must not admit the batch, watermark=%d", wm)
	}

	// Registering boot-b (epoch 2) makes the whole batch eligible at once.
	mustRegister(t, ctx, store, identity.Claim{Device: device, Boot: "boot-b", Previous: 1, Agent: "a"})
	if wm, _ := primary.Watermark(ctx); wm != 2 {
		t.Fatalf("expected both frames admitted together, watermark=%d", wm)
	}
	if _, err := primary.EventByKey(ctx, identity.Key{Device: device, Epoch: 1, Sequence: 1}); err != nil {
		t.Fatalf("boot-a frame missing: %v", err)
	}
	if _, err := primary.EventByKey(ctx, identity.Key{Device: device, Epoch: 2, Sequence: 2}); err != nil {
		t.Fatalf("boot-b frame missing: %v", err)
	}
	resolved, err := primary.Unclaimed(ctx, ledger.UnclaimedFilter{
		Device: device, State: ledger.UnclaimedAdmitted, Limit: 10,
	}, false)
	if err != nil || len(resolved.Batches) != 1 || resolved.Batches[0].BatchID != batchID {
		t.Fatalf("batch should be marked admitted: %+v err=%v", resolved, err)
	}
}

// TestRejectedBatchCanBeResubmitted shows a rejected batch does not poison the
// fingerprint: corrected frames submitted later take the normal path.
func TestRejectedBatchCanBeResubmitted(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	primary := ledger.NewPrimary(pool)
	store := identity.NewStore(pool).WithClaimHook(primary.ClaimHook())
	device := identity.Device{Tenant: "synthetic", Source: "meter-resubmit"}

	// A clean batch and a clashing batch on the same sequence.
	clean, err := primary.Submit(ctx, []identity.Frame{frame("meter-resubmit", "boot", 1, 100)})
	if err != nil || !clean.Held {
		t.Fatalf("park clean: %v", err)
	}
	clash, err := primary.Submit(ctx, []identity.Frame{frame("meter-resubmit", "boot", 1, 200)})
	if err != nil || !clash.Held {
		t.Fatalf("park clash: %v", err)
	}
	mustRegister(t, ctx, store, identity.Claim{Device: device, Boot: "boot", Previous: 0, Agent: "a"})

	// Clash is rejected; clean owns sequence 1 with reading 100.
	states := batchStates(t, ctx, primary, device)
	if !contains(states[ledger.UnclaimedRejected], clash.HeldRows[0].BatchID) {
		t.Fatalf("clash should be rejected: %+v", states)
	}

	// After registration the same corrected content as the accepted event now
	// goes through normal admission and dedupes, rather than being held again.
	outcome, err := primary.Submit(ctx, []identity.Frame{frame("meter-resubmit", "boot", 1, 100)})
	if err != nil {
		t.Fatalf("resubmit corrected frame: %v", err)
	}
	if outcome.Held || len(outcome.Admitted) != 1 || !outcome.Admitted[0].Duplicate {
		t.Fatalf("corrected resubmit should dedupe via normal path: %+v", outcome)
	}
	if wm, _ := primary.Watermark(ctx); wm != 1 {
		t.Fatalf("resubmit must not add a commit, watermark=%d", wm)
	}
}
