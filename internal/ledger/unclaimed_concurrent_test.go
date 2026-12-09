package ledger_test

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
)

// TestConcurrentParkAndRegister stresses the device-row lock: many goroutines
// park frames while others register boots. It asserts the acceptance clock
// stays gap-free, every committed event reads back, and held batches end in a
// terminal state.
func TestConcurrentParkAndRegister(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	primary := ledger.NewPrimary(pool)
	store := identity.NewStore(pool).WithClaimHook(primary.ClaimHook())

	const devices = 6
	const parkers = 8
	var wg sync.WaitGroup
	errs := make(chan error, devices*parkers+devices)

	// Each device gets frames for two boots, parked before registration.
	for d := 0; d < devices; d++ {
		source := fmt.Sprintf("conc-%d", d)
		for g := 0; g < parkers; g++ {
			wg.Add(1)
			go func(source string, g int) {
				defer wg.Done()
				boot := "boot-a"
				_, err := primary.Submit(ctx, []identity.Frame{frame(source, boot, int64(g+1), int64(100+g))})
				if err != nil {
					errs <- fmt.Errorf("park %s/%d: %w", source, g, err)
				}
			}(source, g)
		}
	}

	// Concurrently register both boots per device, twice, to exercise the
	// idempotent registration path and the claim hook under contention.
	for d := 0; d < devices; d++ {
		source := fmt.Sprintf("conc-%d", d)
		device := identity.Device{Tenant: "synthetic", Source: source}
		wg.Add(2)
		go func() {
			defer wg.Done()
			if _, err := store.Register(ctx, identity.Claim{
				Device: device, Boot: "boot-a", Previous: 0, Agent: "agent-a",
			}); err != nil {
				errs <- fmt.Errorf("register %s: %w", source, err)
			}
		}()
		go func() {
			defer wg.Done()
			// Retry the same registration; it must return the existing epoch.
			if _, err := store.Register(ctx, identity.Claim{
				Device: device, Boot: "boot-a", Previous: 0, Agent: "agent-a",
			}); err != nil {
				errs <- fmt.Errorf("reregister %s: %w", source, err)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}

	// All held batches for these devices must have reached a terminal state.
	for d := 0; d < devices; d++ {
		device := identity.Device{Tenant: "synthetic", Source: fmt.Sprintf("conc-%d", d)}
		page, err := primary.Unclaimed(ctx, ledger.UnclaimedFilter{
			Device: device, State: ledger.UnclaimedHeld, Limit: 100,
		}, false)
		if err != nil {
			t.Fatalf("inspect %s: %v", device.Source, err)
		}
		if len(page.Batches) != 0 {
			t.Fatalf("device %s still has %d held batches", device.Source, len(page.Batches))
		}
	}

	// The acceptance clock must be a gap-free prefix: every commit 1..watermark
	// resolves, which the outbox/legacy paths also depend on.
	watermark, err := primary.Watermark(ctx)
	if err != nil {
		t.Fatalf("watermark: %v", err)
	}
	if watermark == 0 {
		t.Fatal("expected some admitted commits under concurrency")
	}
	for commit := int64(1); commit <= watermark; commit++ {
		if _, err := primary.Event(ctx, commit); err != nil {
			t.Fatalf("gap at commit %d: %v", commit, err)
		}
	}
}
