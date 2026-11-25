package control

import (
	"context"
	"errors"
	"fmt"

	"epochvalve/internal/identity"
	"github.com/jackc/pgx/v5"
)

const changeColumns = `change_id,requested_revision,source_mode,destination,fence,
	reason,state,result_revision,requested_at,resolved_at`

func scanChange(row pgx.Row) (Change, error) {
	var change Change
	err := row.Scan(&change.ID, &change.ExpectedRevision, &change.SourceMode, &change.Destination,
		&change.Fence, &change.Reason, &change.Status, &change.ResultRevision, &change.RequestedAt,
		&change.ResolvedAt)
	return change, err
}

func getChange(ctx context.Context, db queryRower, id string) (Change, error) {
	change, err := scanChange(db.QueryRow(ctx, "SELECT "+changeColumns+" FROM route_changes WHERE change_id=$1", id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Change{}, ErrChangeMissing
	}
	if err != nil {
		return Change{}, fmt.Errorf("read route change: %w", err)
	}
	return change, nil
}

func (s *Service) Get(ctx context.Context, id string) (Change, error) {
	if err := ValidateID(id); err != nil {
		return Change{}, err
	}
	return getChange(ctx, s.pool, id)
}

func (s *Service) Waiting(ctx context.Context) (*Change, error) {
	row := s.pool.QueryRow(ctx, "SELECT "+changeColumns+" FROM route_changes WHERE state='pending'")
	change, err := scanChange(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read pending route change: %w", err)
	}
	return &change, nil
}

func (s *Service) History(ctx context.Context, after int64, limit int) ([]Revision, error) {
	if after < 0 || limit < 1 || limit > 100 {
		return nil, fmt.Errorf("%w: invalid routing history page", identity.ErrInvalid)
	}
	rows, err := s.pool.Query(ctx, `
		SELECT revision,mode,fence,change_id,applied_at FROM route_revisions
		WHERE revision>$1 ORDER BY revision LIMIT $2`, after, limit)
	if err != nil {
		return nil, fmt.Errorf("open routing history: %w", err)
	}
	defer rows.Close()
	result := make([]Revision, 0, limit)
	for rows.Next() {
		var revision Revision
		if err := rows.Scan(&revision.Number, &revision.Mode, &revision.Fence, &revision.ChangeID,
			&revision.AppliedAt); err != nil {
			return nil, fmt.Errorf("decode routing revision: %w", err)
		}
		result = append(result, revision)
	}
	return result, rows.Err()
}
