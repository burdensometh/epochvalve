package gateway

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"time"

	"epochvalve/internal/control"
	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
)

type Current struct {
	ledger.Head
	Route      control.State `json:"route"`
	ServedFrom string        `json:"served_from"`
	Fallback   string        `json:"fallback,omitempty"`

	// Degraded-only fields. They are omitted on ordinary responses so the
	// established contract is unchanged when the primary is healthy.
	Fence             int64                   `json:"fence,omitempty"`
	Degraded          bool                    `json:"degraded,omitempty"`
	DegradedReason    string                  `json:"degraded_reason,omitempty"`
	Boundary          *ledger.CutoverBoundary `json:"boundary,omitempty"`
	BoundaryFence     int64                   `json:"boundary_fence,omitempty"`
	Confirmation      *Confirmation           `json:"confirmation,omitempty"`
	DegradedJournalID int64                   `json:"degraded_journal_id,omitempty"`
}

func (s *Service) current(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	device := fromPath(r)
	attemptCtx, cancel := context.WithTimeout(ctx, primaryAttemptBudget)
	defer cancel()
	view, err := s.buildCurrent(attemptCtx, device)
	if err == nil {
		writeJSON(w, http.StatusOK, view)
		return
	}
	if !isPrimaryOutage(err) {
		s.fail(w, r, err)
		return
	}
	s.Logger.Warn("primary current read unavailable; serving cutover boundary head",
		"device", device, "error", err)
	s.degradedCurrent(w, r, ctx, device, err)
}

// buildCurrent is the authoritative-primary read path. The primary accepted
// head is the authority; when the route is on target the target projection is
// verified against it before being preferred, and the legacy layout is the
// final equivalent fallback.
func (s *Service) buildCurrent(ctx context.Context, device identity.Device) (Current, error) {
	route, err := s.Control.Current(ctx)
	if err != nil {
		return Current{}, err
	}
	head, err := s.Primary.Current(ctx, device)
	if err != nil {
		return Current{}, err
	}
	view := Current{Head: head, Route: route, ServedFrom: "authority"}
	if head.Event == nil {
		return view, nil
	}
	authority := *head.Event
	if route.Mode == control.Target {
		if candidate, valid := s.tryTarget(ctx, authority); valid {
			view.Event = &candidate
			view.ServedFrom = "target"
			s.metrics.targetReads.Add(1)
			return view, nil
		}
		view.Fallback = "target_unavailable_or_behind"
	}
	candidate, err := s.Primary.LegacyEvent(ctx, authority.Reference)
	if err == nil && equivalent(authority, candidate) {
		view.Event = &candidate
		view.ServedFrom = "legacy"
		s.metrics.legacyReads.Add(1)
	} else if view.Fallback == "" {
		view.Fallback = "legacy_unavailable_or_inconsistent"
	}
	if view.Fallback != "" {
		s.metrics.fallbackReads.Add(1)
	}
	return view, nil
}

func (s *Service) tryTarget(ctx context.Context, authority ledger.Event) (ledger.Event, bool) {
	targetCtx, cancel := context.WithTimeout(ctx, 350*time.Millisecond)
	defer cancel()
	pointer, err := s.Target.HeadRefs(targetCtx, authority.Device)
	if err != nil || pointer != authority.Reference {
		return ledger.Event{}, false
	}
	candidate, err := s.Target.Event(targetCtx, authority.Reference)
	if err != nil || candidate.Validate() != nil || !equivalent(authority, candidate) {
		return ledger.Event{}, false
	}
	return candidate, true
}

func equivalent(a, b ledger.Event) bool {
	return a.Reference == b.Reference && a.Key == b.Key && a.Digest == b.Digest &&
		a.Boot == b.Boot && a.RouteRevision == b.RouteRevision && a.AcceptedAt.Equal(b.AcceptedAt)
}

func (s *Service) history(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	device := fromPath(r)
	if err := device.Validate(); err != nil {
		s.fail(w, r, err)
		return
	}
	after, err := optionNumber(r, "after", 0, 0, math.MaxInt64)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	requestedThrough, err := throughOption(r, after)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	epoch, err := optionNumber(r, "epoch", 0, 0, math.MaxInt64)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	limit, err := optionNumber(r, "limit", 25, 1, 100)
	if err != nil {
		s.fail(w, r, err)
		return
	}

	attemptCtx, cancel := context.WithTimeout(ctx, primaryAttemptBudget)
	defer cancel()
	page, err := s.readPrimaryHistory(attemptCtx, device, after, requestedThrough, epoch, int(limit))
	if err == nil {
		writeJSON(w, http.StatusOK, page)
		return
	}
	if !isPrimaryOutage(err) {
		s.fail(w, r, err)
		return
	}
	s.Logger.Warn("primary history read unavailable; serving cutover boundary",
		"device", device, "after", after, "error", err)
	s.degradedHistory(w, r, ctx, device, after, epoch, int(limit), requestedThrough, err)
}

// throughOption parses an optional explicit through while enforcing the same
// lower bound as the established contract. The upper bound (the primary
// watermark) is applied by readPrimaryHistory when the authority is reachable;
// in degraded mode the cutover fence becomes the upper bound.
func throughOption(r *http.Request, after int64) (*int64, error) {
	raw, ok := r.URL.Query()["through"]
	if !ok {
		return nil, nil
	}
	if len(raw) != 1 {
		return nil, fmt.Errorf("%w: through occurs more than once", identity.ErrInvalid)
	}
	value, err := parseNumber("through", raw[0], after, math.MaxInt64)
	if err != nil {
		return nil, err
	}
	return &value, nil
}

func (s *Service) readPrimaryHistory(ctx context.Context, device identity.Device, after int64,
	requestedThrough *int64, epoch int64, limit int) (ledger.HistoryPage, error) {
	if _, err := s.Identity.State(ctx, device); err != nil {
		return ledger.HistoryPage{}, err
	}
	watermark, err := s.Primary.Watermark(ctx)
	if err != nil {
		return ledger.HistoryPage{}, err
	}
	through := watermark
	if requestedThrough != nil {
		if *requestedThrough > watermark {
			return ledger.HistoryPage{}, fmt.Errorf("%w: through exceeds the committed primary watermark",
				identity.ErrInvalid)
		}
		through = *requestedThrough
	}
	return s.Primary.History(ctx, ledger.HistoryRequest{
		Device: device, Epoch: epoch, AfterCommit: after, ThroughCommit: through, Limit: limit,
	})
}

func (s *Service) event(w http.ResponseWriter, r *http.Request) {
	epoch, err := parseNumber("epoch", r.PathValue("epoch"), 1, math.MaxInt64)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	sequence, err := parseNumber("sequence", r.PathValue("sequence"), 0, math.MaxInt64)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	key := identity.Key{Device: fromPath(r), Epoch: epoch, Sequence: sequence}
	event, err := s.Primary.EventByKey(r.Context(), key)
	if err == nil {
		writeJSON(w, http.StatusOK, event)
		return
	}
	if !isPrimaryOutage(err) {
		s.fail(w, r, err)
		return
	}
	s.Logger.Warn("primary event read unavailable; checking cutover boundary", "key", key.EventID(), "error", err)
	s.degradedEvent(w, r, r.Context(), key, err)
}

func (s *Service) receipt(w http.ResponseWriter, r *http.Request) {
	commit, err := parseNumber("commit", r.PathValue("commit"), 1, math.MaxInt64)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	event, err := s.Primary.Event(r.Context(), commit)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	target, err := s.Target.Receipt(r.Context(), event.Reference)
	if err != nil {
		s.fail(w, r, fmt.Errorf("inspect receipt: %w", err))
		return
	}
	writeJSON(w, http.StatusOK, target)
}
