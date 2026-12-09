package gateway

import (
	"fmt"
	"math"
	"net/http"

	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
)

func (s *Service) unclaimed(w http.ResponseWriter, r *http.Request) {
	after, err := optionNumber(r, "after", 0, 0, math.MaxInt64)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	limit, err := optionNumber(r, "limit", 25, 1, 100)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	state := r.URL.Query().Get("state")
	switch state {
	case "", ledger.UnclaimedHeld, ledger.UnclaimedAdmitted, ledger.UnclaimedRejected:
	default:
		s.fail(w, r, fmt.Errorf("%w: unknown unclaimed state", identity.ErrInvalid))
		return
	}
	page, err := s.Primary.Unclaimed(r.Context(), ledger.UnclaimedFilter{
		Device: fromPath(r), State: state, After: after, Limit: int(limit),
	}, r.URL.Query().Has("frames"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}
