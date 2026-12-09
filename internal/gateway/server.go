package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"epochvalve/internal/audit"
	"epochvalve/internal/control"
	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
)

type Service struct {
	Identity *identity.Store
	Primary  *ledger.Primary
	Target   *ledger.Target
	Control  *control.Service
	Audit    *audit.Service
	Logger   *slog.Logger
	metrics  metrics
}

type metrics struct {
	requests             atomic.Uint64
	badInput             atomic.Uint64
	conflicts            atomic.Uint64
	serviceErrors        atomic.Uint64
	accepted             atomic.Uint64
	duplicates           atomic.Uint64
	legacyReads          atomic.Uint64
	targetReads          atomic.Uint64
	fallbackReads        atomic.Uint64
	degradedHistoryReads atomic.Uint64
	degradedCurrentReads atomic.Uint64
	degradedEventReads   atomic.Uint64
}

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/live", s.live)
	mux.HandleFunc("GET /health/ready", s.ready)
	mux.HandleFunc("GET /metrics", s.statistics)
	mux.HandleFunc("POST /v1/epochs", s.register)
	mux.HandleFunc("GET /v1/devices/{tenant}", s.directory)
	mux.HandleFunc("GET /v1/devices/{tenant}/{source}", s.device)
	mux.HandleFunc("GET /v1/devices/{tenant}/{source}/boots/{boot}", s.bootStatus)
	mux.HandleFunc("GET /v1/devices/{tenant}/{source}/epochs", s.epochs)
	mux.HandleFunc("GET /v1/devices/{tenant}/{source}/current", s.current)
	mux.HandleFunc("GET /v1/devices/{tenant}/{source}/events", s.history)
	mux.HandleFunc("GET /v1/devices/{tenant}/{source}/events/{epoch}/{sequence}", s.event)
	mux.HandleFunc("POST /v1/events", s.accept)
	mux.HandleFunc("GET /v1/export", s.exportEvents)
	mux.HandleFunc("POST /v1/events/batch", s.batch)
	mux.HandleFunc("GET /v1/receipts/{commit}", s.receipt)
	mux.HandleFunc("GET /v1/routes", s.route)
	mux.HandleFunc("GET /v1/routes/history", s.routeHistory)
	mux.HandleFunc("POST /v1/routes/changes", s.requestChange)
	mux.HandleFunc("GET /v1/routes/changes/{id}", s.getChange)
	mux.HandleFunc("POST /v1/routes/changes/{id}/approve", s.approve)
	mux.HandleFunc("POST /v1/routes/changes/{id}/cancel", s.cancel)
	mux.HandleFunc("GET /v1/routes/changes/{id}/coverage", s.coverage)
	mux.HandleFunc("GET /v1/audit", s.reconcile)
	mux.HandleFunc("GET /v1/audit/frontier", s.frontier)
	mux.HandleFunc("GET /v1/audit/epochs/{tenant}/{source}", s.epochAudit)
	mux.HandleFunc("GET /v1/audit/heads/{tenant}/{source}", s.heads)
	mux.HandleFunc("GET /v1/transport/outbox", s.outbox)
	mux.HandleFunc("GET /v1/transport/rejections", s.rejections)
	mux.HandleFunc("GET /v1/transport/status", s.transportStatus)
	mux.HandleFunc("GET /v1/transport/commits/{commit}", s.trace)
	mux.HandleFunc("POST /v1/transport/replay", s.replay)
	mux.HandleFunc("GET /v1/transport/replay/{id}", s.replayStatus)
	// Degraded boundary reads and their review evidence. The /v1/degraded
	// family is the canonical surface; the /v1/routes aliases keep the
	// boundary evidence next to route state.
	mux.HandleFunc("GET /v1/degraded/status", s.degradedStatus)
	mux.HandleFunc("GET /v1/degraded/reads", s.degradedReads)
	mux.HandleFunc("GET /v1/degraded/boundaries", s.degradedBoundaries)
	mux.HandleFunc("GET /v1/degraded/journal", s.degradedReads)
	mux.HandleFunc("GET /v1/routes/degraded", s.degradedStatus)
	mux.HandleFunc("GET /v1/routes/degraded-reads", s.degradedReads)
	mux.HandleFunc("GET /v1/routes/boundaries", s.degradedBoundaries)
	mux.HandleFunc("GET /v1/audit/degraded", s.degradedStatus)
	mux.HandleFunc("GET /v1/audit/degraded-reads", s.degradedReads)
	mux.HandleFunc("GET /v1/audit/boundaries", s.degradedBoundaries)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.metrics.requests.Add(1)
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		ctx, cancel := context.WithTimeout(r.Context(), 12*time.Second)
		defer cancel()
		mux.ServeHTTP(w, r.WithContext(ctx))
	})
}

type problem struct {
	Code     string            `json:"code"`
	Message  string            `json:"message"`
	Coverage *control.Coverage `json:"coverage,omitempty"`
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func (s *Service) fail(w http.ResponseWriter, r *http.Request, err error) {
	status := http.StatusServiceUnavailable
	var detail problem
	switch {
	case errors.Is(err, identity.ErrInvalid):
		status = http.StatusBadRequest
		detail = problem{Code: "invalid_request", Message: err.Error()}
		s.metrics.badInput.Add(1)
	case errors.Is(err, identity.ErrDevice), errors.Is(err, identity.ErrBoot),
		errors.Is(err, ledger.ErrEventMissing), errors.Is(err, control.ErrChangeMissing):
		status = http.StatusNotFound
		detail = problem{Code: "not_found", Message: err.Error()}
	case errors.Is(err, control.ErrNotCaughtUp):
		status = http.StatusConflict
		detail = problem{Code: "target_behind", Message: err.Error()}
		var coverage *control.CoverageError
		if errors.As(err, &coverage) {
			detail.Coverage = &coverage.Result
		}
		s.metrics.conflicts.Add(1)
	case errors.Is(err, ErrBoundaryUnconfirmed):
		status = http.StatusConflict
		detail = problem{Code: "boundary_unconfirmed", Message: err.Error()}
		s.metrics.conflicts.Add(1)
	case errors.Is(err, ledger.ErrBoundaryMissing):
		status = http.StatusServiceUnavailable
		detail = problem{Code: "degraded_boundary_unavailable", Message: err.Error()}
		s.metrics.serviceErrors.Add(1)
	case errors.Is(err, identity.ErrConflict), errors.Is(err, identity.ErrPrecondition),
		errors.Is(err, control.ErrRoutingPrecondition):
		status = http.StatusConflict
		detail = problem{Code: "conflict", Message: err.Error()}
		s.metrics.conflicts.Add(1)
	default:
		detail = problem{Code: "service_unavailable", Message: "persistent operation unavailable"}
		s.metrics.serviceErrors.Add(1)
		s.Logger.Warn("request failed", "method", r.Method, "route", r.Pattern, "error", err)
	}
	writeJSON(w, status, detail)
}

func decode(w http.ResponseWriter, r *http.Request, maxBytes int64, out any) error {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		return fmt.Errorf("%w: application/json required", identity.ErrInvalid)
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	defer r.Body.Close()
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(out); err != nil {
		return fmt.Errorf("%w: decode JSON: %v", identity.ErrInvalid, err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return fmt.Errorf("%w: expected one JSON value", identity.ErrInvalid)
	}
	return nil
}

func fromPath(r *http.Request) identity.Device {
	return identity.Device{Tenant: r.PathValue("tenant"), Source: r.PathValue("source")}
}

func parseNumber(name, value string, minimum, maximum int64) (int64, error) {
	result, err := strconv.ParseInt(value, 10, 64)
	if err != nil || result < minimum || result > maximum {
		return 0, fmt.Errorf("%w: invalid %s", identity.ErrInvalid, name)
	}
	return result, nil
}

func optionNumber(r *http.Request, name string, otherwise, minimum, maximum int64) (int64, error) {
	raw, ok := r.URL.Query()[name]
	if !ok {
		return otherwise, nil
	}
	if len(raw) != 1 {
		return 0, fmt.Errorf("%w: %s occurs more than once", identity.ErrInvalid, name)
	}
	return parseNumber(name, raw[0], minimum, maximum)
}

func (s *Service) live(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "alive"})
}

func (s *Service) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	state, err := s.Control.Current(ctx)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ready", "route": state})
}

func (s *Service) statistics(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]uint64{
		"requests":               s.metrics.requests.Load(),
		"invalid_requests":       s.metrics.badInput.Load(),
		"conflicts":              s.metrics.conflicts.Load(),
		"errors":                 s.metrics.serviceErrors.Load(),
		"accepted":               s.metrics.accepted.Load(),
		"duplicates":             s.metrics.duplicates.Load(),
		"legacy_reads":           s.metrics.legacyReads.Load(),
		"target_reads":           s.metrics.targetReads.Load(),
		"fallback_reads":         s.metrics.fallbackReads.Load(),
		"degraded_history_reads": s.metrics.degradedHistoryReads.Load(),
		"degraded_current_reads": s.metrics.degradedCurrentReads.Load(),
		"degraded_event_reads":   s.metrics.degradedEventReads.Load(),
	})
}
