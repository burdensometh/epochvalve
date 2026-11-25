package ledger

import (
	"context"
	"errors"
	"fmt"

	"epochvalve/internal/identity"
)

type ExportRequest struct {
	After   int64
	Through int64
	Tenant  string
}

func (r ExportRequest) Validate() error {
	if r.After < 0 || r.Through < r.After || r.Through-r.After > 2048 {
		return fmt.Errorf("%w: export covers at most 2048 commits", identity.ErrInvalid)
	}
	if r.Tenant != "" {
		return (identity.Device{Tenant: r.Tenant, Source: "all"}).Validate()
	}
	return nil
}

type ExportCursor struct {
	Requested ExportRequest
	LastEvent int64
	Count     int
}

func (p *Primary) Stream(ctx context.Context, request ExportRequest, send func(Event) error) (ExportCursor, error) {
	if err := request.Validate(); err != nil {
		return ExportCursor{}, err
	}
	if send == nil {
		return ExportCursor{}, errors.New("missing event export sink")
	}
	watermark, err := p.Watermark(ctx)
	if err != nil {
		return ExportCursor{}, err
	}
	if request.Through > watermark {
		return ExportCursor{}, fmt.Errorf("%w: export end exceeds committed watermark", identity.ErrInvalid)
	}
	rows, err := p.pool.Query(ctx, "SELECT "+primaryColumns+`
		FROM admissions a WHERE a.commit_no>$1 AND a.commit_no<=$2
			AND ($3='' OR a.tenant=$3) ORDER BY a.commit_no`,
		request.After, request.Through, request.Tenant)
	if err != nil {
		return ExportCursor{}, fmt.Errorf("open accepted event export: %w", err)
	}
	defer rows.Close()
	cursor := ExportCursor{Requested: request, LastEvent: request.After}
	for rows.Next() {
		event, err := readEvent(rows)
		if err != nil {
			return cursor, fmt.Errorf("decode accepted event export: %w", err)
		}
		if err := event.Validate(); err != nil {
			return cursor, fmt.Errorf("validate accepted event export: %w", err)
		}
		if err := send(event); err != nil {
			return cursor, fmt.Errorf("deliver exported commit %d: %w", event.Commit, err)
		}
		cursor.LastEvent = event.Commit
		cursor.Count++
	}
	return cursor, rows.Err()
}
