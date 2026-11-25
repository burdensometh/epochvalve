package audit

import (
	"context"
	"errors"
	"fmt"

	"epochvalve/internal/identity"
	"github.com/jackc/pgx/v5"
)

type DeviceWindow struct {
	Device     identity.Device
	AfterEpoch int64
	Limit      int
}

type EpochCounts struct {
	Epoch                    int64    `json:"epoch"`
	Boot                     string   `json:"boot"`
	RegisteredBy             string   `json:"registered_by"`
	Retired                  bool     `json:"retired"`
	Accepted                 int64    `json:"accepted"`
	Legacy                   int64    `json:"legacy"`
	Published                int64    `json:"published"`
	Projected                int64    `json:"projected"`
	Confirmed                int64    `json:"confirmed"`
	Late                     int64    `json:"accepted_after_retirement"`
	FirstCommit              *int64   `json:"first_commit,omitempty"`
	LastCommit               *int64   `json:"last_commit,omitempty"`
	AcceptedMaximumSequence  *int64   `json:"accepted_maximum_sequence,omitempty"`
	ProjectedMaximumSequence *int64   `json:"projected_maximum_sequence,omitempty"`
	Flags                    []string `json:"flags"`
}

type EpochReport struct {
	Device      identity.Device `json:"device"`
	ActiveEpoch int64           `json:"active_epoch"`
	Watermark   int64           `json:"watermark"`
	NextAfter   *int64          `json:"next_after,omitempty"`
	Epochs      []EpochCounts   `json:"epochs"`
}

func (s *Service) InspectEpochs(ctx context.Context, window DeviceWindow) (EpochReport, error) {
	if err := window.Device.Validate(); err != nil {
		return EpochReport{}, err
	}
	if window.AfterEpoch < 0 || window.Limit < 1 || window.Limit > 64 {
		return EpochReport{}, fmt.Errorf("%w: invalid epoch audit page", identity.ErrInvalid)
	}
	report := EpochReport{Device: window.Device, Epochs: make([]EpochCounts, 0, window.Limit)}
	if err := s.readPrimaryEpochs(ctx, window, &report); err != nil {
		return EpochReport{}, err
	}
	if len(report.Epochs) == 0 {
		return report, nil
	}
	if err := s.readProjectedEpochs(ctx, &report); err != nil {
		return EpochReport{}, err
	}
	for i := range report.Epochs {
		annotateEpoch(&report.Epochs[i])
	}
	return report, nil
}

func (s *Service) readPrimaryEpochs(ctx context.Context, window DeviceWindow, report *EpochReport) error {
	source, err := s.primary.BeginTx(ctx, pgx.TxOptions{
		IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return fmt.Errorf("begin epoch inspection: %w", err)
	}
	defer source.Rollback(ctx)
	err = source.QueryRow(ctx, `
		SELECT d.active_epoch,c.last_commit FROM devices d CROSS JOIN acceptance_clock c
		WHERE d.tenant=$1 AND d.source=$2 AND c.singleton`, report.Device.Tenant, report.Device.Source).
		Scan(&report.ActiveEpoch, &report.Watermark)
	if errors.Is(err, pgx.ErrNoRows) {
		return identity.ErrDevice
	}
	if err != nil {
		return fmt.Errorf("pin epoch audit window: %w", err)
	}
	if err := readPrimaryEpochRows(ctx, source, window, report); err != nil {
		return err
	}
	if err := source.Commit(ctx); err != nil {
		return fmt.Errorf("finish epoch inspection: %w", err)
	}
	return nil
}

func readPrimaryEpochRows(ctx context.Context, source pgx.Tx, window DeviceWindow, report *EpochReport) error {
	rows, err := source.Query(ctx, `
		WITH epoch_page AS (
			SELECT tenant,source,epoch,boot,agent,retired_at
			FROM device_epochs
			WHERE tenant=$1 AND source=$2 AND epoch>$3
			ORDER BY epoch LIMIT $4
		)
		SELECT e.epoch,e.boot,e.agent,e.retired_at IS NOT NULL,
			count(a.commit_no),count(l.commit_no),count(o.commit_no) FILTER (WHERE o.state='published'),
			count(a.commit_no) FILTER (WHERE e.retired_at IS NOT NULL AND a.accepted_at>e.retired_at),
			min(a.commit_no),max(a.commit_no),max(a.sequence)
		FROM epoch_page e
		LEFT JOIN admissions a USING (tenant,source,epoch)
		LEFT JOIN publish_outbox o ON a.commit_no=o.commit_no
		LEFT JOIN legacy_frames l ON a.commit_no=l.commit_no AND a.event_id=l.event_id
		GROUP BY e.epoch,e.boot,e.agent,e.retired_at ORDER BY e.epoch`,
		window.Device.Tenant, window.Device.Source, window.AfterEpoch, window.Limit+1)
	if err != nil {
		return fmt.Errorf("read primary epoch evidence: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var row EpochCounts
		err := rows.Scan(&row.Epoch, &row.Boot, &row.RegisteredBy, &row.Retired,
			&row.Accepted, &row.Legacy, &row.Published, &row.Late, &row.FirstCommit, &row.LastCommit,
			&row.AcceptedMaximumSequence)
		if err != nil {
			return fmt.Errorf("decode primary epoch evidence: %w", err)
		}
		if len(report.Epochs) == window.Limit {
			next := report.Epochs[len(report.Epochs)-1].Epoch
			report.NextAfter = &next
			break
		}
		report.Epochs = append(report.Epochs, row)
	}
	return rows.Err()
}

func (s *Service) readProjectedEpochs(ctx context.Context, report *EpochReport) error {
	epochs := make([]int64, 0, len(report.Epochs))
	byEpoch := make(map[int64]*EpochCounts, len(report.Epochs))
	for i := range report.Epochs {
		row := &report.Epochs[i]
		epochs = append(epochs, row.Epoch)
		byEpoch[row.Epoch] = row
	}

	rows, err := s.target.Query(ctx, `
		SELECT p.epoch,count(*),count(r.commit_no),max(p.sequence)
		FROM projected_frames p LEFT JOIN projection_receipts r
			ON p.commit_no=r.commit_no AND p.event_id=r.event_id
		WHERE p.tenant=$1 AND p.source=$2 AND p.epoch=ANY($3::bigint[])
			AND p.commit_no<=$4
		GROUP BY p.epoch ORDER BY p.epoch`, report.Device.Tenant, report.Device.Source, epochs, report.Watermark)
	if err != nil {
		return fmt.Errorf("read target epoch evidence: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var epoch, projected, confirmed int64
		var seq *int64
		if err := rows.Scan(&epoch, &projected, &confirmed, &seq); err != nil {
			return fmt.Errorf("decode target epoch evidence: %w", err)
		}
		row := byEpoch[epoch]
		row.Projected = projected
		row.Confirmed = confirmed
		row.ProjectedMaximumSequence = seq
	}
	return rows.Err()
}

func sequenceEqual(a, b *int64) bool {
	switch {
	case a == nil || b == nil:
		return a == b
	default:
		return *a == *b
	}
}

func annotateEpoch(row *EpochCounts) {
	row.Flags = make([]string, 0, 4)
	if row.Legacy != row.Accepted {
		row.Flags = append(row.Flags, "legacy_count_differs")
	}
	if row.Projected != row.Accepted {
		row.Flags = append(row.Flags, "projected_count_differs")
	}
	if row.Projected != row.Confirmed {
		row.Flags = append(row.Flags, "target_receipts_differ")
	}
	if !sequenceEqual(row.AcceptedMaximumSequence, row.ProjectedMaximumSequence) {
		row.Flags = append(row.Flags, "sequence_maxima_differ")
	}
}
