package gateway

import (
	"net/http"

	"epochvalve/internal/backfill"
)

// backfillLegacy plans or applies the target-evidence -> legacy repair for a
// selected commit scope. With apply=false (the default) it returns the
// classification report without writing; apply=true records the journal and
// restores genuinely missing legacy facts.
func (s *Service) backfillLegacy(w http.ResponseWriter, r *http.Request) {
	var input backfill.Input
	if err := decode(w, r, 4096, &input); err != nil {
		s.fail(w, r, err)
		return
	}
	if input.ID == "" {
		input.ID = backfill.DefaultID(input.After, input.Through, input.Tenant, input.Source)
	}
	report, err := s.Repair.Run(r.Context(), input)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	status := http.StatusOK
	if input.Apply {
		status = http.StatusAccepted
	}
	writeJSON(w, status, report)
}

// backfillStatus returns the append-only confirmation history of a backfill
// request id.
func (s *Service) backfillStatus(w http.ResponseWriter, r *http.Request) {
	journal, err := s.Repair.Journal(r.Context(), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, journal)
}
