package ledger

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

func (p *Primary) LegacyEvent(ctx context.Context, ref Reference) (Event, error) {
	var event Event
	var stamp string
	var tags []byte
	err := p.pool.QueryRow(ctx, `
		SELECT l.commit_no,l.event_id,l.tenant,l.source,l.epoch,l.sequence,a.boot,
			l.body_kind,l.observed_at,l.reading,l.units,l.tags,l.message,
			a.digest,a.route_revision,a.accepted_at
		FROM legacy_frames l JOIN admissions a USING (commit_no)
		WHERE l.commit_no=$1 AND l.event_id=$2`, ref.Commit, ref.EventID).
		Scan(&event.Commit, &event.Reference.EventID, &event.Tenant, &event.Source, &event.Epoch, &event.Sequence,
			&event.Boot, &event.Body.Kind, &stamp, &event.Body.Reading, &event.Body.Units, &tags,
			&event.Body.Message, &event.Digest, &event.RouteRevision, &event.AcceptedAt)
	if err != nil {
		return eventResult(Event{}, err)
	}
	event.Body.ObservedAt, err = time.Parse(time.RFC3339Nano, stamp)
	if err != nil {
		return Event{}, fmt.Errorf("decode legacy event timestamp: %w", err)
	}
	if err := json.Unmarshal(tags, &event.Body.Tags); err != nil {
		return Event{}, fmt.Errorf("decode legacy event tags: %w", err)
	}
	if err := event.Validate(); err != nil {
		return Event{}, fmt.Errorf("validate legacy event: %w", err)
	}
	return event, nil
}
