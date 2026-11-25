package gateway

import (
	"net/http"

	"epochvalve/internal/identity"
)

func (s *Service) directory(w http.ResponseWriter, r *http.Request) {
	limit, err := optionNumber(r, "limit", 25, 1, 100)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	request := identity.DirectoryRequest{
		Tenant: r.PathValue("tenant"),
		After:  r.URL.Query().Get("after"),
		Limit:  int(limit),
	}
	result, err := s.Identity.Directory(r.Context(), request)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Service) bootStatus(w http.ResponseWriter, r *http.Request) {
	result, err := s.Identity.StatusForBoot(r.Context(), fromPath(r), r.PathValue("boot"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Service) frontier(w http.ResponseWriter, r *http.Request) {
	limit, err := optionNumber(r, "limit", 20, 1, 200)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	report, err := s.Audit.InspectFrontier(r.Context(), int(limit))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}
