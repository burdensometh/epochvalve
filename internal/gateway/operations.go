package gateway

import (
	"fmt"
	"math"
	"net/http"

	"epochvalve/internal/audit"
	"epochvalve/internal/control"
	"epochvalve/internal/identity"
)

func (s *Service) route(w http.ResponseWriter, r *http.Request) {
	current, err := s.Control.Current(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	pending, err := s.Control.Waiting(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		control.State
		Pending *control.Change `json:"pending,omitempty"`
	}{State: current, Pending: pending})
}

func (s *Service) routeHistory(w http.ResponseWriter, r *http.Request) {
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
	revisions, err := s.Control.History(r.Context(), after, int(limit))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, revisions)
}

func (s *Service) requestChange(w http.ResponseWriter, r *http.Request) {
	var input control.Request
	if err := decode(w, r, 2048, &input); err != nil {
		s.fail(w, r, err)
		return
	}
	change, err := s.Control.Request(r.Context(), input)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusAccepted, change)
}

func (s *Service) getChange(w http.ResponseWriter, r *http.Request) {
	change, err := s.Control.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, change)
}

func (s *Service) approve(w http.ResponseWriter, r *http.Request) {
	change, err := s.Control.Approve(r.Context(), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, change)
}

func (s *Service) cancel(w http.ResponseWriter, r *http.Request) {
	change, err := s.Control.Cancel(r.Context(), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, change)
}

func (s *Service) coverage(w http.ResponseWriter, r *http.Request) {
	change, err := s.Control.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	result, err := s.Control.Coverage(r.Context(), change.Fence)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Service) reconcile(w http.ResponseWriter, r *http.Request) {
	after, err := optionNumber(r, "after", 0, 0, math.MaxInt64)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	through, err := optionNumber(r, "through", -1, 0, math.MaxInt64)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	scan, err := optionNumber(r, "scan", 128, 1, 1024)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	limit, err := optionNumber(r, "differences", 40, 1, 200)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	request := audit.Request{After: after, ScanLimit: int(scan), DifferenceLimit: int(limit)}
	if through >= 0 {
		request.Through = &through
	}
	report, err := s.Audit.Inspect(r.Context(), request)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func (s *Service) heads(w http.ResponseWriter, r *http.Request) {
	report, err := s.Audit.InspectHeads(r.Context(), fromPath(r))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func (s *Service) outbox(w http.ResponseWriter, r *http.Request) {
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
	filter := r.URL.Query().Get("state")
	switch filter {
	case "", "ready", "leased", "published":
	default:
		s.fail(w, r, fmt.Errorf("%w: unknown outbox state", identity.ErrInvalid))
		return
	}
	result, err := s.Primary.Jobs(r.Context(), after, filter, int(limit))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Service) rejections(w http.ResponseWriter, r *http.Request) {
	limit, err := optionNumber(r, "limit", 25, 1, 100)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	commitFilter := r.URL.Query().Get("commit")
	if commitFilter != "" {
		commit, err := parseNumber("commit", commitFilter, 1, math.MaxInt64)
		if err != nil {
			s.fail(w, r, err)
			return
		}
		result, err := s.Target.RejectionsForCommit(r.Context(), commit)
		if err != nil {
			s.fail(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, result)
		return
	}
	result, err := s.Target.Rejections(r.Context(), int(limit))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Service) transportStatus(w http.ResponseWriter, r *http.Request) {
	report, err := s.Primary.OutboxStats(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}
