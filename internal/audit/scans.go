package audit

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
	"github.com/jackc/pgx/v5"
)

func primaryRows(ctx context.Context, tx pgx.Tx, window Window) (map[int64]primaryRow, error) {
	rows, err := tx.Query(ctx, `
		SELECT commit_no,event_id,tenant,source,epoch,sequence,boot,payload,
			digest,route_revision,accepted_at,coalesce(o.state,'absent')
		FROM admissions a LEFT JOIN publish_outbox o USING (commit_no)
		WHERE commit_no>$1 AND commit_no<=$2 ORDER BY commit_no`, window.After, window.Through)
	if err != nil {
		return nil, fmt.Errorf("scan authoritative admissions: %w", err)
	}
	defer rows.Close()
	result := make(map[int64]primaryRow)
	for rows.Next() {
		var entry primaryRow
		var raw []byte
		event := &entry.Event
		err := rows.Scan(&event.Ref.Commit, &event.Ref.EventID, &event.Key.Tenant, &event.Key.Source,
			&event.Key.Epoch, &event.Key.Sequence, &event.Boot, &raw, &event.StoredDigest,
			&event.Revision, &event.ReceivedAt, &entry.Outbox)
		if err != nil {
			return nil, fmt.Errorf("decode authoritative admission: %w", err)
		}
		decodeSample(event, raw)
		result[event.Ref.Commit] = entry
	}
	return result, rows.Err()
}

func legacyRows(ctx context.Context, tx pgx.Tx, window Window) (map[int64]physical, error) {
	rows, err := tx.Query(ctx, `
		SELECT commit_no,event_id,tenant,source,epoch,sequence,body_kind,observed_at,
			reading,units,tags,message
		FROM legacy_frames WHERE commit_no>$1 AND commit_no<=$2 ORDER BY commit_no`,
		window.After, window.Through)
	if err != nil {
		return nil, fmt.Errorf("scan physical legacy rows: %w", err)
	}
	defer rows.Close()
	result := make(map[int64]physical)
	for rows.Next() {
		var row physical
		var sample identity.Sample
		var stamp string
		var tags []byte
		err := rows.Scan(&row.Ref.Commit, &row.Ref.EventID, &row.Key.Tenant, &row.Key.Source,
			&row.Key.Epoch, &row.Key.Sequence, &sample.Kind, &stamp, &sample.Reading, &sample.Units,
			&tags, &sample.Message)
		if err != nil {
			return nil, fmt.Errorf("decode legacy projection columns: %w", err)
		}
		sample.ObservedAt, err = time.Parse(time.RFC3339Nano, stamp)
		if err != nil {
			row.Invalid = "legacy timestamp cannot be decoded"
		} else if err := json.Unmarshal(tags, &sample.Tags); err != nil {
			row.Invalid = "legacy tags cannot be decoded"
		} else {
			encodeSample(&row, sample)
		}
		result[row.Ref.Commit] = row
	}
	return result, rows.Err()
}

func targetRows(ctx context.Context, tx pgx.Tx, window Window) (map[int64]physical, error) {
	rows, err := tx.Query(ctx, `
		SELECT commit_no,event_id,tenant,source,epoch,sequence,boot,body,
			digest,route_revision,accepted_at
		FROM projected_frames WHERE commit_no>$1 AND commit_no<=$2 ORDER BY commit_no`,
		window.After, window.Through)
	if err != nil {
		return nil, fmt.Errorf("scan physical target rows: %w", err)
	}
	defer rows.Close()
	result := make(map[int64]physical)
	for rows.Next() {
		var row physical
		var raw []byte
		err := rows.Scan(&row.Ref.Commit, &row.Ref.EventID, &row.Key.Tenant, &row.Key.Source,
			&row.Key.Epoch, &row.Key.Sequence, &row.Boot, &raw, &row.StoredDigest, &row.Revision, &row.ReceivedAt)
		if err != nil {
			return nil, fmt.Errorf("decode target projection columns: %w", err)
		}
		decodeSample(&row, raw)
		result[row.Ref.Commit] = row
	}
	return result, rows.Err()
}

func receiptRows(ctx context.Context, tx pgx.Tx, window Window) (map[int64]ledger.Reference, error) {
	rows, err := tx.Query(ctx, `
		SELECT commit_no,event_id FROM projection_receipts
		WHERE commit_no>$1 AND commit_no<=$2 ORDER BY commit_no`, window.After, window.Through)
	if err != nil {
		return nil, fmt.Errorf("scan physical receipts: %w", err)
	}
	defer rows.Close()
	result := make(map[int64]ledger.Reference)
	for rows.Next() {
		var ref ledger.Reference
		if err := rows.Scan(&ref.Commit, &ref.EventID); err != nil {
			return nil, fmt.Errorf("decode target receipt: %w", err)
		}
		result[ref.Commit] = ref
	}
	return result, rows.Err()
}

func decodeSample(row *physical, raw []byte) {
	var sample identity.Sample
	if err := json.Unmarshal(raw, &sample); err != nil {
		row.Invalid = "sample cannot be decoded"
		return
	}
	encodeSample(row, sample)
	if row.Invalid == "" && row.Digest != row.StoredDigest {
		row.Invalid = "stored digest disagrees with content"
	}
}

func encodeSample(row *physical, sample identity.Sample) {
	_, digest, err := sample.Encode()
	if err != nil {
		row.Invalid = "sample fails validation"
		return
	}
	row.Digest = digest
	if err := row.Key.Validate(); err != nil {
		row.Invalid = "invalid natural key"
	} else if row.Key.EventID() != row.Ref.EventID {
		row.Invalid = "event id disagrees with natural key"
	}
}
