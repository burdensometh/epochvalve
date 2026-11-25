package gateway

import (
	"bufio"
	"encoding/json"
	"math"
	"net/http"

	"epochvalve/internal/ledger"
)

type exportRecord struct {
	Type    string        `json:"type"`
	Event   *ledger.Event `json:"event,omitempty"`
	After   *int64        `json:"after,omitempty"`
	Through *int64        `json:"through,omitempty"`
	Count   *int          `json:"count,omitempty"`
}

func (s *Service) exportEvents(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	after, err := optionNumber(r, "after", 0, 0, math.MaxInt64)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	watermark, err := s.Primary.Watermark(ctx)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	defaultThrough := after
	if after <= watermark {
		defaultThrough += min(watermark-after, 2048)
	}
	through, err := optionNumber(r, "through", defaultThrough, after, watermark)
	if err != nil {
		s.fail(w, r, err)
		return
	}

	request := ledger.ExportRequest{After: after, Through: through, Tenant: r.URL.Query().Get("tenant")}
	buffer := bufio.NewWriterSize(w, 16<<10)
	encoder := json.NewEncoder(buffer)
	started := false
	start := func() error {
		if started {
			return nil
		}
		started = true
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.WriteHeader(http.StatusOK)
		return encoder.Encode(exportRecord{Type: "window", After: &after, Through: &through})
	}
	cursor, err := s.Primary.Stream(ctx, request, func(event ledger.Event) error {
		if err := start(); err != nil {
			return err
		}
		return encoder.Encode(exportRecord{Type: "event", Event: &event})
	})
	if err != nil {
		if !started {
			s.fail(w, r, err)
			return
		}
		_ = encoder.Encode(exportRecord{Type: "incomplete", After: &cursor.LastEvent})
		_ = buffer.Flush()
		s.Logger.Warn("acceptance export interrupted", "last_event", cursor.LastEvent, "error", err)
		return
	}
	if err := start(); err != nil {
		return
	}
	if err := encoder.Encode(exportRecord{Type: "complete", Through: &through, Count: &cursor.Count}); err != nil {
		return
	}
	_ = buffer.Flush()
}
