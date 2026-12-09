package gateway

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"epochvalve/internal/control"
	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
)

// ErrBoundaryUnconfirmed marks a read whose requested data is outside the
// cutover-confirmed prefix and therefore cannot be confirmed while the primary
// authority is unreachable. It is reported explicitly instead of being masked
// as an empty result.
var ErrBoundaryUnconfirmed = errors.New("requested data is outside the cutover-confirmed boundary and the primary authority is unavailable")

const (
	confirmationHistoryServed       = "boundary_prefix_served"
	confirmationHistoryExtends      = "request_extends_beyond_boundary"
	confirmationHistoryBeyondWindow = "window_entirely_beyond_boundary"
	confirmationCurrentHead         = "boundary_head_confirmed"
	confirmationCurrentEmpty        = "boundary_empty_head"
	confirmationEventConfirmed      = "boundary_event_confirmed"
	confirmationBeyondUnconfirmed   = "beyond_boundary_unconfirmed"

	degradedReasonPrimaryDown = "primary_unreachable"

	// primaryAttemptBudget bounds the normal-path attempt before falling back
	// to the target boundary. The outer request context still owns the total
	// deadline and is reused for the degraded target reads.
	primaryAttemptBudget = 4 * time.Second
	degradedOpBudget     = 3 * time.Second
	journalBudget        = 2 * time.Second
	probeBudget          = 800 * time.Millisecond
	detailLimit          = 400
)

// Confirmation is the machine-readable, reader-facing statement of what the
// degraded response can and cannot vouch for.
type Confirmation struct {
	State            string `json:"state"`
	Message          string `json:"message"`
	WithinBoundary   bool   `json:"within_boundary"`
	BeyondBoundary   bool   `json:"beyond_boundary"`
	RequestedThrough *int64 `json:"requested_through,omitempty"`
	EffectiveThrough int64  `json:"effective_through"`
	HeadScope        string `json:"head_scope,omitempty"`
	LiveHead         string `json:"live_head,omitempty"`
	BeyondFrames     int64  `json:"beyond_boundary_frames,omitempty"`
	BeyondMaxCommit  int64  `json:"beyond_boundary_max_commit,omitempty"`
}

// historyResponse keeps the canonical history page shape and adds the degraded
// confirmation block only on boundary-served responses.
type historyResponse struct {
	ledger.HistoryPage
	Fence             int64                   `json:"fence,omitempty"`
	Degraded          bool                    `json:"degraded,omitempty"`
	DegradedReason    string                  `json:"degraded_reason,omitempty"`
	Boundary          *ledger.CutoverBoundary `json:"boundary,omitempty"`
	BoundaryFence     int64                   `json:"boundary_fence,omitempty"`
	Confirmation      *Confirmation           `json:"confirmation,omitempty"`
	DegradedJournalID int64                   `json:"degraded_journal_id,omitempty"`
}

// eventResponse wraps a single event with the same degraded block. Embedding
// ledger.Event keeps every event field at the top level.
type eventResponse struct {
	ledger.Event
	Degraded          bool                    `json:"degraded,omitempty"`
	DegradedReason    string                  `json:"degraded_reason,omitempty"`
	Boundary          *ledger.CutoverBoundary `json:"boundary,omitempty"`
	BoundaryFence     int64                   `json:"boundary_fence,omitempty"`
	Confirmation      *Confirmation           `json:"confirmation,omitempty"`
	DegradedJournalID int64                   `json:"degraded_journal_id,omitempty"`
}

// isPrimaryOutage classifies a normal-path failure as "the authority is not
// reachable right now" rather than a business-level answer. Sentinel-wrapped
// domain errors mean the primary answered and must keep their usual mapping.
func isPrimaryOutage(err error) bool {
	if err == nil {
		return false
	}
	return !errors.Is(err, identity.ErrInvalid) &&
		!errors.Is(err, identity.ErrDevice) &&
		!errors.Is(err, identity.ErrBoot) &&
		!errors.Is(err, identity.ErrConflict) &&
		!errors.Is(err, identity.ErrPrecondition) &&
		!errors.Is(err, ledger.ErrEventMissing) &&
		!errors.Is(err, ledger.ErrProjectionConflict) &&
		!errors.Is(err, control.ErrChangeMissing) &&
		!errors.Is(err, control.ErrRoutingPrecondition) &&
		!errors.Is(err, control.ErrNotCaughtUp)
}

func (s *Service) loadBoundary(ctx context.Context) (ledger.CutoverBoundary, error) {
	bctx, cancel := context.WithTimeout(ctx, degradedOpBudget)
	defer cancel()
	return s.Target.LatestCutoverBoundary(bctx)
}

func (s *Service) journalDegraded(ctx context.Context, entry ledger.DegradedRead) int64 {
	if entry.RequestID == "" {
		entry.RequestID = newDegradedRequestID()
	}
	entry.Detail = truncateDetail(entry.Detail)
	jctx, cancel := context.WithTimeout(ctx, journalBudget)
	defer cancel()
	id, err := s.Target.RecordDegradedRead(jctx, entry)
	if err != nil {
		s.Logger.Warn("degraded read journal write failed",
			"endpoint", entry.Endpoint, "device", entry.Tenant+"/"+entry.Source, "error", err)
		return 0
	}
	return id
}

func newDegradedRequestID() string {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return ""
	}
	return "deg-" + hex.EncodeToString(raw[:])
}

func requestIDFromHeader(r *http.Request) string {
	id := strings.TrimSpace(r.Header.Get("X-Request-Id"))
	if id == "" {
		return ""
	}
	if len(id) > 128 {
		id = id[:128]
	}
	return id
}

func truncateDetail(detail string) string {
	if len(detail) <= detailLimit {
		return detail
	}
	return detail[:detailLimit]
}

func setDegradedHeaders(w http.ResponseWriter, boundary ledger.CutoverBoundary, state string) {
	w.Header().Set("X-EpochValve-Degraded", "true")
	w.Header().Set("X-EpochValve-Boundary-Fence", strconv.FormatInt(boundary.Fence, 10))
	w.Header().Set("X-EpochValve-Confirmation", state)
}

// historyConfirmation computes the effective window and the explicit reader
// status for a degraded history query.
func historyConfirmation(boundary ledger.CutoverBoundary, requested *int64, after int64) (state string, effective int64, beyond, within bool) {
	requestedThrough := boundary.Fence
	if requested != nil {
		requestedThrough = *requested
	}
	effective = min(requestedThrough, boundary.Fence)
	switch {
	// The history window is (after, through] on commit numbers, so after ==
	// fence already asks for commits strictly above the confirmed boundary.
	case after >= boundary.Fence:
		return confirmationHistoryBeyondWindow, effective, true, false
	case requestedThrough > boundary.Fence:
		return confirmationHistoryExtends, effective, true, true
	default:
		return confirmationHistoryServed, effective, false, true
	}
}

func historyConfirmationMessage(state string, b ledger.CutoverBoundary, requested *int64, after int64) string {
	cut := fmt.Sprintf("the target layout was verified contiguous through commit %d at route revision %d (change %s)",
		b.Fence, b.RouteRevision, b.ChangeID)
	switch state {
	case confirmationHistoryBeyondWindow:
		return fmt.Sprintf("Primary authority is unavailable. The requested window starts after commit %d, "+
			"which is beyond the cutover-confirmed boundary %d; %s. Events beyond the boundary cannot be "+
			"confirmed and are explicitly not returned as data.", after, b.Fence, cut)
	case confirmationHistoryExtends:
		requestedThrough := b.Fence
		if requested != nil {
			requestedThrough = *requested
		}
		return fmt.Sprintf("Primary authority is unavailable. History is served from the independent target "+
			"layout through the cutover-confirmed boundary commit %d (%s). The requested through %d extends "+
			"beyond that boundary; commits after %d are unconfirmed and are omitted rather than presented as "+
			"authoritative history.", b.Fence, cut, requestedThrough, b.Fence)
	default:
		return fmt.Sprintf("Primary authority is unavailable. History is served from the independent target "+
			"layout through the cutover-confirmed boundary commit %d; %s. The returned prefix is the complete "+
			"batch confirmed at cutover.", b.Fence, cut)
	}
}

func (s *Service) degradedHistory(w http.ResponseWriter, r *http.Request, ctx context.Context,
	device identity.Device, after, epoch int64, limit int, requestedThrough *int64, cause error) {
	boundary, err := s.loadBoundary(ctx)
	if err != nil {
		s.boundaryFailure(w, r, err)
		return
	}
	state, effective, beyond, within := historyConfirmation(boundary, requestedThrough, after)
	page := ledger.HistoryPage{Events: []ledger.Event{}, ThroughCommit: effective}
	if after <= boundary.Fence {
		opCtx, cancel := context.WithTimeout(ctx, degradedOpBudget)
		page, err = s.Target.History(opCtx, ledger.HistoryRequest{
			Device: device, Epoch: epoch, AfterCommit: after, ThroughCommit: effective, Limit: limit,
		})
		cancel()
		if err != nil {
			s.fail(w, r, fmt.Errorf("read boundary history from target: %w", err))
			return
		}
	}
	confirmation := &Confirmation{
		State:            state,
		Message:          historyConfirmationMessage(state, boundary, requestedThrough, after),
		WithinBoundary:   within,
		BeyondBoundary:   beyond,
		RequestedThrough: requestedThrough,
		EffectiveThrough: effective,
	}
	journalID := s.journalDegraded(ctx, ledger.DegradedRead{
		RequestID:        requestIDFromHeader(r),
		Tenant:           device.Tenant,
		Source:           device.Source,
		Endpoint:         "history",
		AfterCommit:      after,
		RequestedThrough: requestedThrough,
		EffectiveThrough: effective,
		Epoch:            epoch,
		Limit:            limit,
		BoundaryChangeID: boundary.ChangeID,
		BoundaryRevision: boundary.RouteRevision,
		BoundaryFence:    boundary.Fence,
		Outcome:          state,
		ReturnedCount:    len(page.Events),
		PrimaryReachable: false,
		Detail:           cause.Error(),
	})
	setDegradedHeaders(w, boundary, state)
	s.metrics.degradedHistoryReads.Add(1)
	writeJSON(w, http.StatusOK, historyResponse{
		HistoryPage:       page,
		Fence:             boundary.Fence,
		Degraded:          true,
		DegradedReason:    degradedReasonPrimaryDown,
		Boundary:          &boundary,
		BoundaryFence:     boundary.Fence,
		Confirmation:      confirmation,
		DegradedJournalID: journalID,
	})
}

func (s *Service) degradedCurrent(w http.ResponseWriter, r *http.Request, ctx context.Context,
	device identity.Device, cause error) {
	boundary, err := s.loadBoundary(ctx)
	if err != nil {
		s.boundaryFailure(w, r, err)
		return
	}
	opCtx, cancel := context.WithTimeout(ctx, degradedOpBudget)
	headEvent, headErr := s.Target.BoundaryHead(opCtx, device, boundary.Fence)
	cancel()
	if headErr != nil {
		s.fail(w, r, fmt.Errorf("read boundary head from target: %w", headErr))
		return
	}
	statCtx, statCancel := context.WithTimeout(ctx, degradedOpBudget)
	stats, statErr := s.Target.DeviceProjectionStats(statCtx, device, boundary.Fence)
	statCancel()
	if statErr != nil {
		s.fail(w, r, fmt.Errorf("read target device stats: %w", statErr))
		return
	}

	state := confirmationCurrentEmpty
	activeEpoch := int64(0)
	var event *ledger.Event
	headMessage := "No event for this device is stored in the confirmed prefix through the cutover boundary. " +
		"The device head at the boundary is therefore empty or unknown from the boundary certificate; the live " +
		"current head cannot be confirmed while the primary is unavailable. This response is an explicit " +
		"unconfirmed-head statement, not an empty-device result."
	if headEvent != nil {
		state = confirmationCurrentHead
		activeEpoch = headEvent.Epoch
		event = headEvent
		headMessage = fmt.Sprintf("Primary authority is unavailable. The event below is the device head "+
			"reconstructed at the cutover-confirmed boundary commit %d and is confirmed by the cutover "+
			"verification (%s, revision %d). The live current head after commit %d cannot be confirmed while "+
			"the primary is down.", boundary.Fence, boundary.ChangeID, boundary.RouteRevision, boundary.Fence)
	}
	confirmation := &Confirmation{
		State:            state,
		Message:          headMessage,
		WithinBoundary:   true,
		BeyondBoundary:   stats.BeyondBoundary > 0,
		EffectiveThrough: boundary.Fence,
		HeadScope:        "pinned_at_fence",
		LiveHead:         "unconfirmed",
		BeyondFrames:     stats.BeyondBoundary,
		BeyondMaxCommit:  stats.MaxCommit,
	}
	view := Current{
		Head:           ledger.Head{Device: device, ActiveEpoch: activeEpoch, Event: event},
		Route:          control.State{Revision: boundary.RouteRevision, Mode: control.Target, Fence: boundary.Fence, UpdatedAt: boundary.ConfirmedAt},
		ServedFrom:     "target",
		Fence:          boundary.Fence,
		Degraded:       true,
		DegradedReason: degradedReasonPrimaryDown,
		Boundary:       &boundary,
		BoundaryFence:  boundary.Fence,
		Confirmation:   confirmation,
	}
	view.DegradedJournalID = s.journalDegraded(ctx, ledger.DegradedRead{
		RequestID:        requestIDFromHeader(r),
		Tenant:           device.Tenant,
		Source:           device.Source,
		Endpoint:         "current",
		EffectiveThrough: boundary.Fence,
		BoundaryChangeID: boundary.ChangeID,
		BoundaryRevision: boundary.RouteRevision,
		BoundaryFence:    boundary.Fence,
		Outcome:          state,
		ReturnedCount:    boolCount(event != nil),
		PrimaryReachable: false,
		Detail:           cause.Error(),
	})
	setDegradedHeaders(w, boundary, state)
	s.metrics.degradedCurrentReads.Add(1)
	writeJSON(w, http.StatusOK, view)
}

func (s *Service) degradedEvent(w http.ResponseWriter, r *http.Request, ctx context.Context,
	key identity.Key, cause error) {
	boundary, err := s.loadBoundary(ctx)
	if err != nil {
		s.boundaryFailure(w, r, err)
		return
	}
	opCtx, cancel := context.WithTimeout(ctx, degradedOpBudget)
	event, err := s.Target.EventByKey(opCtx, key)
	cancel()
	if err == nil && event.Commit <= boundary.Fence {
		confirmation := &Confirmation{
			State: confirmationEventConfirmed,
			Message: fmt.Sprintf("Primary authority is unavailable; this event is within the "+
				"cutover-confirmed boundary commit %d and is served from the target layout.", boundary.Fence),
			WithinBoundary:   true,
			EffectiveThrough: boundary.Fence,
		}
		journalID := s.journalDegraded(ctx, ledger.DegradedRead{
			RequestID: requestIDFromHeader(r), Tenant: key.Tenant, Source: key.Source, Endpoint: "event",
			Epoch: key.Epoch, EffectiveThrough: boundary.Fence,
			BoundaryChangeID: boundary.ChangeID, BoundaryRevision: boundary.RouteRevision, BoundaryFence: boundary.Fence,
			Outcome: confirmationEventConfirmed, ReturnedCount: 1, PrimaryReachable: false, Detail: cause.Error(),
		})
		setDegradedHeaders(w, boundary, confirmationEventConfirmed)
		s.metrics.degradedEventReads.Add(1)
		writeJSON(w, http.StatusOK, eventResponse{
			Event:             event,
			Degraded:          true,
			DegradedReason:    degradedReasonPrimaryDown,
			Boundary:          &boundary,
			BoundaryFence:     boundary.Fence,
			Confirmation:      confirmation,
			DegradedJournalID: journalID,
		})
		return
	}

	// The event is not provably inside the confirmed prefix: either it sits
	// beyond the fence or the target has no row for the key. Record the
	// attempt and tell the reader explicitly rather than returning not-found
	// as if the event never existed.
	detail := "event absent from target"
	if err != nil {
		detail = err.Error()
	} else {
		detail = fmt.Sprintf("target event commit %d is beyond boundary %d", event.Commit, boundary.Fence)
	}
	s.journalDegraded(ctx, ledger.DegradedRead{
		RequestID: requestIDFromHeader(r), Tenant: key.Tenant, Source: key.Source, Endpoint: "event",
		Epoch: key.Epoch, EffectiveThrough: boundary.Fence,
		BoundaryChangeID: boundary.ChangeID, BoundaryRevision: boundary.RouteRevision, BoundaryFence: boundary.Fence,
		Outcome: confirmationBeyondUnconfirmed, ReturnedCount: 0, PrimaryReachable: false, Detail: detail,
	})
	setDegradedHeaders(w, boundary, confirmationBeyondUnconfirmed)
	s.fail(w, r, fmt.Errorf("%w: %s epoch %d sequence %d is not within the cutover-confirmed boundary "+
		"(fence %d); it may lie beyond the boundary or not yet be projected",
		ErrBoundaryUnconfirmed, key.Device, key.Epoch, key.Sequence, boundary.Fence))
}

func (s *Service) boundaryFailure(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, ledger.ErrBoundaryMissing) {
		s.fail(w, r, fmt.Errorf("%w: primary is unreachable and no target cutover boundary has been confirmed",
			ledger.ErrBoundaryMissing))
		return
	}
	s.fail(w, r, fmt.Errorf("degraded boundary read unavailable: %w", err))
}

func boolCount(ok bool) int {
	if ok {
		return 1
	}
	return 0
}
