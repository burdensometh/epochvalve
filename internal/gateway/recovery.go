package gateway

import (
	"net/http"

	"epochvalve/internal/delivery"
)

func (s *Service) replay(w http.ResponseWriter, r *http.Request) {
	var request delivery.ReplayInput
	if err := decode(w, r, 2048, &request); err != nil {
		s.fail(w, r, err)
		return
	}
	recovery := delivery.Recovery{Primary: s.Primary, Target: s.Target}
	result, err := recovery.Run(r.Context(), request)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	status := http.StatusOK
	if request.Apply {
		status = http.StatusAccepted
	}
	writeJSON(w, status, result)
}

func (s *Service) replayStatus(w http.ResponseWriter, r *http.Request) {
	recovery := delivery.Recovery{Primary: s.Primary, Target: s.Target}
	result, err := recovery.Status(r.Context(), r.PathValue("id"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}
