package gateway

import (
	"math"
	"net/http"

	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
)

func (s *Service) register(w http.ResponseWriter, r *http.Request) {
	var claim identity.Claim
	if err := decode(w, r, 2048, &claim); err != nil {
		s.fail(w, r, err)
		return
	}
	result, err := s.Identity.Register(r.Context(), claim)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	status := http.StatusOK
	if result.Created {
		status = http.StatusCreated
	}
	writeJSON(w, status, result)
}

func (s *Service) device(w http.ResponseWriter, r *http.Request) {
	result, err := s.Identity.State(r.Context(), fromPath(r))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Service) epochs(w http.ResponseWriter, r *http.Request) {
	after, err := optionNumber(r, "after", 0, 0, math.MaxInt64)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	limit, err := optionNumber(r, "limit", 20, 1, 100)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	result, err := s.Identity.History(r.Context(), fromPath(r), after, int(limit))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Service) accept(w http.ResponseWriter, r *http.Request) {
	var frame identity.Frame
	if err := decode(w, r, 16<<10, &frame); err != nil {
		s.fail(w, r, err)
		return
	}
	outcome, err := s.Primary.Submit(r.Context(), []identity.Frame{frame})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if outcome.Held {
		s.metrics.held.Add(1)
		writeJSON(w, http.StatusAccepted, heldResult{State: ledger.UnclaimedHeld, Events: outcome.HeldRows})
		return
	}
	entry := outcome.Admitted[0]
	status := http.StatusCreated
	if entry.Duplicate {
		status = http.StatusOK
		s.metrics.duplicates.Add(1)
	} else {
		s.metrics.accepted.Add(1)
	}
	writeJSON(w, status, entry)
}

type heldResult struct {
	State  string                 `json:"state"`
	Events []ledger.HeldAdmission `json:"events"`
}

type batchRequest struct {
	Events []identity.Frame `json:"events"`
}

type batchResult struct {
	Events     []ledger.Admission `json:"events"`
	Created    int                `json:"created"`
	Duplicates int                `json:"duplicates"`
}

type heldBatchResponse struct {
	State      string                 `json:"state"`
	Events     []ledger.HeldAdmission `json:"events"`
	Held       int                    `json:"held"`
	Duplicates int                    `json:"duplicates"`
}

func (s *Service) batch(w http.ResponseWriter, r *http.Request) {
	var input batchRequest
	if err := decode(w, r, 384<<10, &input); err != nil {
		s.fail(w, r, err)
		return
	}
	outcome, err := s.Primary.Submit(r.Context(), input.Events)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if outcome.Held {
		response := heldBatchResponse{
			State:  ledger.UnclaimedHeld,
			Events: outcome.HeldRows,
			Held:   len(outcome.HeldRows),
		}
		for _, entry := range outcome.HeldRows {
			if entry.Duplicate {
				response.Duplicates++
			}
		}
		s.metrics.held.Add(uint64(response.Held - response.Duplicates))
		writeJSON(w, http.StatusAccepted, response)
		return
	}
	entries := outcome.Admitted
	response := batchResult{Events: entries}
	for _, entry := range entries {
		if entry.Duplicate {
			response.Duplicates++
		} else {
			response.Created++
		}
	}
	s.metrics.accepted.Add(uint64(response.Created))
	s.metrics.duplicates.Add(uint64(response.Duplicates))
	status := http.StatusOK
	if response.Created > 0 {
		status = http.StatusCreated
	}
	writeJSON(w, status, response)
}
