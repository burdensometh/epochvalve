package gateway

import (
	"math"
	"net/http"

	"epochvalve/internal/audit"
	"epochvalve/internal/ledger"
)

func (s *Service) epochAudit(w http.ResponseWriter, r *http.Request) {
	after, err := optionNumber(r, "after", 0, 0, math.MaxInt64)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	limit, err := optionNumber(r, "limit", 20, 1, 64)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	report, err := s.Audit.InspectEpochs(r.Context(), audit.DeviceWindow{
		Device: fromPath(r), AfterEpoch: after, Limit: int(limit),
	})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func (s *Service) trace(w http.ResponseWriter, r *http.Request) {
	commit, err := parseNumber("commit", r.PathValue("commit"), 1, math.MaxInt64)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	result, err := ledger.Trace(r.Context(), s.Primary, s.Target, commit)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}
