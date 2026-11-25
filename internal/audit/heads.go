package audit

import (
	"context"
	"errors"
	"fmt"

	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
	"github.com/jackc/pgx/v5"
)

func (s *Service) InspectHeads(ctx context.Context, device identity.Device) (HeadReading, error) {
	if err := device.Validate(); err != nil {
		return HeadReading{}, err
	}
	options := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	source, err := s.primary.BeginTx(ctx, options)
	if err != nil {
		return HeadReading{}, fmt.Errorf("open source head snapshot: %w", err)
	}
	defer source.Rollback(ctx)
	result, err := readSourceHeads(ctx, source, device)
	if err != nil {
		return HeadReading{}, err
	}
	if err := source.Commit(ctx); err != nil {
		return HeadReading{}, fmt.Errorf("finish source head snapshot: %w", err)
	}

	target, err := s.target.BeginTx(ctx, options)
	if err != nil {
		return HeadReading{}, fmt.Errorf("open target head snapshot: %w", err)
	}
	defer target.Rollback(ctx)
	if err := readTargetHeads(ctx, target, device, &result); err != nil {
		return HeadReading{}, err
	}
	if err := target.Commit(ctx); err != nil {
		return HeadReading{}, fmt.Errorf("finish target head snapshot: %w", err)
	}
	result.Flags = headFlags(result)
	return result, nil
}

func readSourceHeads(ctx context.Context, tx pgx.Tx, device identity.Device) (HeadReading, error) {
	var result HeadReading
	err := tx.QueryRow(ctx, `SELECT active_epoch FROM devices WHERE tenant=$1 AND source=$2`,
		device.Tenant, device.Source).Scan(&result.ActiveEpoch)
	if errors.Is(err, pgx.ErrNoRows) {
		return HeadReading{}, identity.ErrDevice
	}
	if err != nil {
		return HeadReading{}, fmt.Errorf("read audit epoch: %w", err)
	}
	result.AuthorityExpected, err = optionalRef(tx.QueryRow(ctx, `
		SELECT commit_no,event_id FROM admissions
		WHERE tenant=$1 AND source=$2 AND epoch=$3 ORDER BY sequence DESC LIMIT 1`,
		device.Tenant, device.Source, result.ActiveEpoch))
	if err != nil {
		return HeadReading{}, fmt.Errorf("compute authority head: %w", err)
	}
	result.AuthorityPointer, err = optionalRef(tx.QueryRow(ctx, `
		SELECT a.commit_no,a.event_id FROM accepted_heads h JOIN admissions a USING (commit_no)
		WHERE h.tenant=$1 AND h.source=$2 AND h.epoch=$3`, device.Tenant, device.Source, result.ActiveEpoch))
	if err != nil {
		return HeadReading{}, fmt.Errorf("read authority head pointer: %w", err)
	}
	result.LegacyMaximum, err = optionalRef(tx.QueryRow(ctx, `
		SELECT commit_no,event_id FROM legacy_frames
		WHERE tenant=$1 AND source=$2 AND epoch=$3 ORDER BY sequence DESC LIMIT 1`,
		device.Tenant, device.Source, result.ActiveEpoch))
	if err != nil {
		return HeadReading{}, fmt.Errorf("read legacy head: %w", err)
	}
	return result, nil
}

func readTargetHeads(ctx context.Context, tx pgx.Tx, device identity.Device, result *HeadReading) error {
	var err error
	result.TargetMaximum, err = optionalRef(tx.QueryRow(ctx, `
		SELECT commit_no,event_id FROM projected_frames
		WHERE tenant=$1 AND source=$2 AND epoch=$3 ORDER BY sequence DESC LIMIT 1`,
		device.Tenant, device.Source, result.ActiveEpoch))
	if err != nil {
		return fmt.Errorf("read target event maximum: %w", err)
	}
	result.TargetPointer, err = optionalRef(tx.QueryRow(ctx, `
		SELECT p.commit_no,p.event_id FROM projected_heads h JOIN projected_frames p USING (event_id)
		WHERE h.tenant=$1 AND h.source=$2 AND h.epoch=$3`, device.Tenant, device.Source, result.ActiveEpoch))
	if err != nil {
		return fmt.Errorf("read target head pointer: %w", err)
	}
	return nil
}

func optionalRef(row pgx.Row) (*ledger.Reference, error) {
	var ref ledger.Reference
	err := row.Scan(&ref.Commit, &ref.EventID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &ref, nil
}

func headFlags(reading HeadReading) []string {
	flags := make([]string, 0, 4)
	if !equalRef(reading.AuthorityExpected, reading.AuthorityPointer) {
		flags = append(flags, "authority_pointer_mismatch")
	}
	if !equalRef(reading.AuthorityExpected, reading.LegacyMaximum) {
		flags = append(flags, "legacy_maximum_mismatch")
	}
	if !equalRef(reading.TargetMaximum, reading.TargetPointer) {
		flags = append(flags, "target_pointer_mismatch")
	}
	if !equalRef(reading.AuthorityExpected, reading.TargetMaximum) {
		flags = append(flags, "target_head_differs")
	}
	return flags
}
