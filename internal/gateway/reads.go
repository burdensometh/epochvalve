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
}

func (s *Service) current(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	route, err := s.Control.Current(ctx)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	head, err := s.Primary.Current(ctx, fromPath(r))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	view := Current{Head: head, Route: route, ServedFrom: "authority"}
	if head.Event == nil {
		writeJSON(w, http.StatusOK, view)
		return
	}
	authority := *head.Event
	if route.Mode == control.Target {
		if candidate, valid := s.tryTarget(ctx, authority); valid {
			view.Event = &candidate
			view.ServedFrom = "target"
			s.metrics.targetReads.Add(1)
			writeJSON(w, http.StatusOK, view)
			return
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
	writeJSON(w, http.StatusOK, view)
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
	if _, err := s.Identity.State(ctx, device); err != nil {
		s.fail(w, r, err)
		return
	}
	after, err := optionNumber(r, "after", 0, 0, math.MaxInt64)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	watermark, err := s.Primary.Watermark(ctx)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	through, err := optionNumber(r, "through", watermark, after, watermark)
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
	result, err := s.Primary.History(ctx, ledger.HistoryRequest{
		Device: device, Epoch: epoch, AfterCommit: after, ThroughCommit: through, Limit: int(limit),
	})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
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
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, event)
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
	quarantined, err := s.Target.RejectionsForCommit(r.Context(), commit)
	if err != nil {
		s.fail(w, r, fmt.Errorf("inspect receipt rejections: %w", err))
		return
	}
	writeJSON(w, http.StatusOK, receiptView{ReceiptStatus: target, Rejections: quarantined})
}

// receiptView pairs the durable receipt confirmation level with any
// quarantined deliveries attributed to the same accepted commit.
type receiptView struct {
	ledger.ReceiptStatus
	Rejections []ledger.Rejection `json:"rejections"`
}
