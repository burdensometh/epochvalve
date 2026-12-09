package gateway

import (
	"fmt"
	"math"
	"net/http"

	"epochvalve/internal/control"
)

// changeView adds the approval's frozen handover delivery result so reading
// an approval record shows what it delivered.
type changeView struct {
	control.Change
	Handover *control.HandoverSummary `json:"handover,omitempty"`
}

func (s *Service) withHandover(w http.ResponseWriter, r *http.Request, change control.Change) {
	view := changeView{Change: change}
	summary, err := s.Control.HandoverRecord(r.Context(), change.ID)
	if err != nil && !isHandoverMissing(err) {
		s.fail(w, r, err)
		return
	}
	view.Handover = summary
	writeJSON(w, http.StatusOK, view)
}

func isHandoverMissing(err error) bool {
	return err == control.ErrHandoverMissing
}

func (s *Service) handover(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	after, err := optionNumber(r, "after", -1, -1, math.MaxInt64)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	limit, err := optionNumber(r, "limit", 4, 1, 16)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	// Omitting after resumes from the verified prefix; passing after=0 replays
	// the manifest from the start.
	page, err := s.Control.Handover(r.Context(), id, int(after), int(limit))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Service) confirmHandover(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	segment, err := parseNumber("segment", r.PathValue("segment"), 0, math.MaxInt64)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	var input control.ConfirmationInput
	if err := decode(w, r, 2048, &input); err != nil {
		s.fail(w, r, err)
		return
	}
	result, err := s.Control.Confirm(r.Context(), id, int(segment), input)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Service) handoverDigest(w http.ResponseWriter, r *http.Request) {
	summary, err := s.Control.HandoverRecord(r.Context(), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if !summary.Complete || summary.DeliveryDigest == nil {
		s.fail(w, r, fmt.Errorf("%w: handover is not fully delivered", control.ErrNotDelivered))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"change_id": summary.ChangeID, "fence": summary.Fence,
		"receipt_count": summary.ReceiptCount, "delivery_digest": *summary.DeliveryDigest,
	})
}
