package gateway

import (
	"context"
	"errors"
	"net/http"

	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
)

// degradedStatus reports the gateway's current read posture and the durable
// boundary evidence. The primary probe is best-effort; this endpoint is served
// from the target and therefore stays available during a primary outage so
// operators and readers can confirm the degraded boundary in use.
func (s *Service) degradedStatus(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	probeCtx, cancel := context.WithTimeout(ctx, probeBudget)
	primaryErr := s.Primary.Ping(probeCtx)
	cancel()
	primaryReachable := primaryErr == nil

	boundary, boundaryErr := s.Target.LatestCutoverBoundary(ctx)
	boundaryView := any(nil)
	var fence int64
	if boundaryErr == nil {
		boundaryView = boundary
		fence = boundary.Fence
	} else if !isMissingBoundary(boundaryErr) {
		s.fail(w, r, boundaryErr)
		return
	}
	journalCount, countErr := s.Target.DegradedReadCount(ctx)
	if countErr != nil {
		s.fail(w, r, countErr)
		return
	}
	mode := "normal"
	if !primaryReachable {
		mode = "degraded_boundary"
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"mode":                mode,
		"primary_reachable":   primaryReachable,
		"primary_probe_error": probeError(primaryErr),
		"boundary":            boundaryView,
		"boundary_fence":      fence,
		"journal_entries":     journalCount,
		"review_endpoints": map[string]string{
			"reads":      "/v1/degraded/reads",
			"boundaries": "/v1/degraded/boundaries",
		},
	})
}

// degradedReads returns the append-only journal of boundary-scoped reads made
// during primary outages. It reads the target store, so the evidence is
// reviewable both during the outage and after the primary recovers.
func (s *Service) degradedReads(w http.ResponseWriter, r *http.Request) {
	after, err := optionNumber(r, "after", 0, 0, 1<<62)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	limit, err := optionNumber(r, "limit", 25, 1, 100)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	device := identity.Device{Tenant: r.URL.Query().Get("tenant"), Source: r.URL.Query().Get("source")}
	if (device.Tenant != "" || device.Source != "") && device.Validate() != nil {
		s.fail(w, r, identity.ErrInvalid)
		return
	}
	reads, err := s.Target.ListDegradedReads(r.Context(), after, int(limit), device)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	page := struct {
		Reads     []ledger.DegradedRead `json:"reads"`
		NextAfter *int64                `json:"next_after,omitempty"`
	}{Reads: reads}
	if len(reads) > int(limit) {
		page.Reads = reads[:limit]
		next := page.Reads[len(page.Reads)-1].ID
		page.NextAfter = &next
	}
	writeJSON(w, http.StatusOK, page)
}

// degradedBoundaries lists every durable cutover boundary certificate.
func (s *Service) degradedBoundaries(w http.ResponseWriter, r *http.Request) {
	after, err := optionNumber(r, "after", 0, 0, 1<<62)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	limit, err := optionNumber(r, "limit", 25, 1, 100)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	boundaries, err := s.Target.ListCutoverBoundaries(r.Context(), after, int(limit))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	page := struct {
		Boundaries []ledger.CutoverBoundary `json:"boundaries"`
		NextAfter  *int64                   `json:"next_after,omitempty"`
	}{Boundaries: boundaries}
	if len(boundaries) > int(limit) {
		page.Boundaries = boundaries[:limit]
		next := page.Boundaries[len(page.Boundaries)-1].RouteRevision
		page.NextAfter = &next
	}
	writeJSON(w, http.StatusOK, page)
}

func isMissingBoundary(err error) bool {
	return errors.Is(err, ledger.ErrBoundaryMissing)
}

func probeError(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
