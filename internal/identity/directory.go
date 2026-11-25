package identity

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

type DirectoryRequest struct {
	Tenant string
	After  string
	Limit  int
}

type DirectoryEntry struct {
	State
	Boot  string `json:"active_boot"`
	Agent string `json:"active_agent"`
}

type DirectoryPage struct {
	Devices   []DirectoryEntry `json:"devices"`
	NextAfter string           `json:"next_after,omitempty"`
}

func (r DirectoryRequest) Validate() error {
	if !namePattern.MatchString(r.Tenant) || r.Limit < 1 || r.Limit > 100 {
		return fmt.Errorf("%w: invalid device directory scope", ErrInvalid)
	}
	if r.After != "" && !namePattern.MatchString(r.After) {
		return fmt.Errorf("%w: invalid device directory cursor", ErrInvalid)
	}
	return nil
}

func (s *Store) Directory(ctx context.Context, request DirectoryRequest) (DirectoryPage, error) {
	if err := request.Validate(); err != nil {
		return DirectoryPage{}, err
	}
	rows, err := s.pool.Query(ctx, `
		SELECT d.source,d.active_epoch,d.updated_at,e.boot,e.agent
		FROM devices d JOIN device_epochs e
			ON e.tenant=d.tenant AND e.source=d.source AND e.epoch=d.active_epoch
		WHERE d.tenant=$1 AND d.source>$2
		ORDER BY d.source LIMIT $3`, request.Tenant, request.After, request.Limit+1)
	if err != nil {
		return DirectoryPage{}, fmt.Errorf("open device directory: %w", err)
	}
	defer rows.Close()
	result := DirectoryPage{Devices: make([]DirectoryEntry, 0, request.Limit)}
	for rows.Next() {
		var entry DirectoryEntry
		entry.Tenant = request.Tenant
		if err := rows.Scan(&entry.Source, &entry.ActiveEpoch, &entry.UpdatedAt, &entry.Boot, &entry.Agent); err != nil {
			return DirectoryPage{}, fmt.Errorf("decode device directory: %w", err)
		}
		if len(result.Devices) == request.Limit {
			result.NextAfter = result.Devices[len(result.Devices)-1].Source
			break
		}
		result.Devices = append(result.Devices, entry)
	}
	return result, rows.Err()
}

type EpochStatus struct {
	Epoch
	ActiveEpoch int64 `json:"active_epoch"`
	Current     bool  `json:"current"`
}

func (s *Store) StatusForBoot(ctx context.Context, device Device, boot string) (EpochStatus, error) {
	if err := device.Validate(); err != nil {
		return EpochStatus{}, err
	}
	if err := ValidateBoot(boot); err != nil {
		return EpochStatus{}, err
	}
	var result EpochStatus
	result.Device = device
	result.Boot = boot
	err := s.pool.QueryRow(ctx, `
		SELECT e.epoch,e.previous_epoch,e.agent,e.registered_at,e.retired_at,d.active_epoch
		FROM device_epochs e JOIN devices d USING (tenant,source)
		WHERE e.tenant=$1 AND e.source=$2 AND e.boot=$3`, device.Tenant, device.Source, boot).
		Scan(&result.Number, &result.Previous, &result.Agent, &result.RegisteredAt, &result.RetiredAt, &result.ActiveEpoch)
	if errors.Is(err, pgx.ErrNoRows) {
		return EpochStatus{}, ErrBoot
	}
	if err != nil {
		return EpochStatus{}, fmt.Errorf("observe boot registration: %w", err)
	}
	result.Current = result.Number == result.ActiveEpoch
	return result, nil
}
