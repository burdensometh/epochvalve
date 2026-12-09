package gateway_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"epochvalve/internal/audit"
	"epochvalve/internal/control"
	"epochvalve/internal/gateway"
	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
	"github.com/jackc/pgx/v5/pgxpool"
)

func envURL(primary, target string) (string, string) {
	return os.Getenv(primary), os.Getenv(target)
}

func resetDB(t *testing.T, uri string, schemas ...string) *pgxpool.Pool {
	t.Helper()
	if uri == "" {
		t.Skip("integration database env vars not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, uri)
	if err != nil {
		t.Fatalf("open %s: %v", uri, err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, `DROP SCHEMA public CASCADE; CREATE SCHEMA public`); err != nil {
		t.Fatalf("reset %s: %v", uri, err)
	}
	for _, schema := range schemas {
		if _, err := pool.Exec(ctx, schema); err != nil {
			t.Fatalf("schema on %s: %v", uri, err)
		}
	}
	return pool
}

func newServer(t *testing.T) (*httptest.Server, *ledger.Primary, *identity.Store) {
	t.Helper()
	primaryURL, targetURL := envURL("EV_GATEWAY_PRIMARY", "EV_GATEWAY_TARGET")
	primaryPool := resetDB(t, primaryURL,
		identity.Schema, ledger.PrimarySchema, control.Schema, ledger.RecoverySchema, ledger.UnclaimedSchema)
	targetPool := resetDB(t, targetURL, ledger.TargetSchema)

	primary := ledger.NewPrimary(primaryPool)
	target := ledger.NewTarget(targetPool)
	store := identity.NewStore(primaryPool).WithClaimHook(primary.ClaimHook())
	service := &gateway.Service{
		Identity: store,
		Primary:  primary,
		Target:   target,
		Control:  control.New(primaryPool, primary, target),
		Audit:    audit.New(primaryPool, targetPool),
		Logger:   testLogger(),
	}
	server := httptest.NewServer(service.Handler())
	t.Cleanup(server.Close)
	return server, primary, store
}

func doJSON(t *testing.T, method, url string, body any) (int, map[string]any) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		reader = bytes.NewReader(raw)
	}
	req, _ := http.NewRequest(method, url, reader)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("http %s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var decoded map[string]any
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &decoded); err != nil {
			t.Fatalf("decode %s: %v body=%s", url, err, raw)
		}
	}
	return resp.StatusCode, decoded
}

func httpFrame(source, boot string, sequence, reading int64) map[string]any {
	return map[string]any{
		"tenant": "synthetic", "source": source, "boot": boot, "sequence": sequence,
		"body": map[string]any{
			"kind":        "pressure",
			"observed_at": time.Date(2026, 11, 20, 11, 12, 13, 0, time.UTC).Format(time.RFC3339Nano),
			"reading":     reading, "units": "pa", "tags": map[string]string{"zone": "test"},
		},
	}
}

// TestHTTPEarlyFrameIsHeldThenClaimed drives the public contract end to end:
// an early frame returns 202 held, is invisible to current/history, then a
// registration returns 201 and the frame becomes the normal head.
func TestHTTPEarlyFrameIsHeldThenClaimed(t *testing.T) {
	server, _, _ := newServer(t)
	base := server.URL
	dev := base + "/v1/devices/synthetic/http-a"

	// Early frame: 202 Accepted (held), not 201 Created.
	status, held := doJSON(t, http.MethodPost, base+"/v1/events", httpFrame("http-a", "boot", 1, 100))
	if status != http.StatusAccepted || held["state"] != ledger.UnclaimedHeld {
		t.Fatalf("early frame should be held, status=%d body=%v", status, held)
	}

	// Inspectable through the unclaimed endpoint.
	status, page := doJSON(t, http.MethodGet, dev+"/unclaimed?frames=true", nil)
	if status != http.StatusOK {
		t.Fatalf("unclaimed listing status=%d", status)
	}
	batches, _ := page["batches"].([]any)
	if len(batches) != 1 {
		t.Fatalf("expected one held batch, got %v", page)
	}

	// Current head stays empty and formal history has no rows.
	status, current := doJSON(t, http.MethodGet, dev+"/current", nil)
	if status != http.StatusOK || current["event"] != nil {
		t.Fatalf("held frame must not become current: %v", current)
	}
	status, history := doJSON(t, http.MethodGet, dev+"/events", nil)
	if status != http.StatusOK || len(history["events"].([]any)) != 0 {
		t.Fatalf("held frame must not appear in history: %v", history)
	}

	// Registering the boot claims it; response carries the claim summary.
	status, reg := doJSON(t, http.MethodPost, base+"/v1/epochs", map[string]any{
		"tenant": "synthetic", "source": "http-a", "boot": "boot",
		"previous_epoch": 0, "agent": "agent-a",
	})
	if status != http.StatusCreated {
		t.Fatalf("registration status=%d body=%v", status, reg)
	}
	claims, ok := reg["claims"].(map[string]any)
	if !ok {
		t.Fatalf("registration missing claims: %v", reg)
	}
	admitted, _ := claims["admitted_batches"].([]any)
	if len(admitted) != 1 {
		t.Fatalf("expected one admitted batch, got %v", claims)
	}

	// The frame is now the current head and present in history.
	status, current = doJSON(t, http.MethodGet, dev+"/current", nil)
	if status != http.StatusOK || current["event"] == nil {
		t.Fatalf("claimed frame should be current: %v", current)
	}
	status, history = doJSON(t, http.MethodGet, dev+"/events", nil)
	if status != http.StatusOK || len(history["events"].([]any)) != 1 {
		t.Fatalf("claimed frame missing from history: %v", history)
	}
}

// TestHTTPHeldBatchDoesNotMoveRouteFence proves the route change fence is
// computed from admitted events only while frames remain parked.
func TestHTTPHeldBatchDoesNotMoveRouteFence(t *testing.T) {
	server, primary, _ := newServer(t)
	base := server.URL

	// Park a frame before any registration; the authority watermark (and thus
	// any route fence) must stay at zero.
	doJSON(t, http.MethodPost, base+"/v1/events/batch", map[string]any{
		"events": []any{httpFrame("http-b", "boot", 1, 1)},
	})
	if wm, err := primary.Watermark(context.Background()); err != nil || wm != 0 {
		t.Fatalf("held batch moved watermark to %d (err=%v)", wm, err)
	}

	// A route request freezes the boundary at the current watermark: zero.
	status, change := doJSON(t, http.MethodPost, base+"/v1/routes/changes", map[string]any{
		"id": "fence-check", "expected_revision": 1, "destination": "target",
		"reason": "held frames must not extend the fence",
	})
	if status != http.StatusAccepted || change["fence"].(float64) != 0 {
		t.Fatalf("route fence should stay 0 while frames are held: status=%d %v", status, change)
	}
}

// TestHTTPConflictRejectsBatchButSparesOthers verifies the per-batch isolation
// rule over the public batch API.
func TestHTTPConflictRejectsBatchButSparesOthers(t *testing.T) {
	server, _, _ := newServer(t)
	base := server.URL
	dev := base + "/v1/devices/synthetic/http-c"

	doJSON(t, http.MethodPost, base+"/v1/events/batch", map[string]any{
		"events": []any{
			httpFrame("http-c", "boot", 1, 11),
			httpFrame("http-c", "boot", 2, 22),
		},
	})
	doJSON(t, http.MethodPost, base+"/v1/events/batch", map[string]any{
		"events": []any{
			httpFrame("http-c", "boot", 1, 999),
			httpFrame("http-c", "boot", 3, 33),
		},
	})
	doJSON(t, http.MethodPost, base+"/v1/epochs", map[string]any{
		"tenant": "synthetic", "source": "http-c", "boot": "boot",
		"previous_epoch": 0, "agent": "agent-a",
	})

	// One admitted, one rejected; the rejected batch's innocent frame 3 absent.
	status, rejected := doJSON(t, http.MethodGet, dev+"/unclaimed?state=rejected", nil)
	if status != http.StatusOK || len(rejected["batches"].([]any)) != 1 {
		t.Fatalf("expected one rejected batch: %v", rejected)
	}
	status, admitted := doJSON(t, http.MethodGet, dev+"/unclaimed?state=admitted", nil)
	if status != http.StatusOK || len(admitted["batches"].([]any)) != 1 {
		t.Fatalf("expected one admitted batch: %v", admitted)
	}
	status, history := doJSON(t, http.MethodGet, dev+"/events", nil)
	if status != http.StatusOK || len(history["events"].([]any)) != 2 {
		t.Fatalf("only the clean batch's two events should be admitted: %v", history)
	}
}

// TestHTTPRepeatedSequenceInBatchRejected confirms malformed client input is
// a 400 rather than a service error, even when the batch would be parked.
func TestHTTPRepeatedSequenceInBatchRejected(t *testing.T) {
	server, _, _ := newServer(t)
	base := server.URL

	status, body := doJSON(t, http.MethodPost, base+"/v1/events/batch", map[string]any{
		"events": []any{
			httpFrame("http-d", "boot", 4, 40),
			httpFrame("http-d", "boot", 4, 41),
		},
	})
	if status != http.StatusBadRequest || body["code"] != "invalid_request" {
		t.Fatalf("repeated sequence should be 400 invalid_request, status=%d body=%v", status, body)
	}
}
