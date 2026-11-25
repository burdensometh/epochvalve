package ledger

import (
	"context"
	_ "embed"
	"fmt"
	"time"

	"epochvalve/internal/identity"
	"github.com/jackc/pgx/v5"
)

//go:embed recovery.sql
var RecoverySchema string

type ReplayRequest struct {
	ID          string    `json:"id"`
	After       int64     `json:"after"`
	Through     int64     `json:"through"`
	Reason      string    `json:"reason"`
	RequestedAt time.Time `json:"requested_at"`
}

type ReplayAction struct {
	Commit              int64     `json:"commit"`
	OriginalAttempt     int       `json:"original_attempt"`
	OriginalPublishedAt time.Time `json:"original_published_at"`
	ScheduledAt         time.Time `json:"scheduled_at"`
}

func (p *Primary) RecordReplay(ctx context.Context, request ReplayRequest) (ReplayRequest, error) {
	if request.ID == "" || request.After < 0 || request.Through < request.After ||
		request.Through-request.After > 1024 {
		return ReplayRequest{}, fmt.Errorf("%w: invalid replay scope", identity.ErrInvalid)
	}
	_, err := p.pool.Exec(ctx, `
		INSERT INTO replay_requests(request_id,after_commit,through_commit,reason)
		VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING`,
		request.ID, request.After, request.Through, request.Reason)
	if err != nil {
		return ReplayRequest{}, fmt.Errorf("record replay request: %w", err)
	}
	saved, err := p.Replay(ctx, request.ID)
	if err != nil {
		return ReplayRequest{}, err
	}
	if saved.After != request.After || saved.Through != request.Through || saved.Reason != request.Reason {
		return ReplayRequest{}, fmt.Errorf("%w: replay id already belongs to another scope", identity.ErrConflict)
	}
	return saved, nil
}

func (p *Primary) Replay(ctx context.Context, id string) (ReplayRequest, error) {
	var request ReplayRequest
	request.ID = id
	err := p.pool.QueryRow(ctx, `
		SELECT after_commit,through_commit,reason,requested_at FROM replay_requests WHERE request_id=$1`,
		id).Scan(&request.After, &request.Through, &request.Reason, &request.RequestedAt)
	if err == pgx.ErrNoRows {
		return ReplayRequest{}, ErrEventMissing
	}
	if err != nil {
		return ReplayRequest{}, fmt.Errorf("read replay request: %w", err)
	}
	return request, nil
}

func (p *Primary) PublishedWindow(ctx context.Context, after, through int64) ([]Job, error) {
	if after < 0 || through < after || through-after > 1024 {
		return nil, fmt.Errorf("%w: invalid published window", identity.ErrInvalid)
	}
	rows, err := p.pool.Query(ctx, `
		SELECT o.commit_no,a.event_id,o.attempts,o.published_at
		FROM publish_outbox o JOIN admissions a USING (commit_no)
		WHERE o.state='published' AND o.commit_no>$1 AND o.commit_no<=$2
		ORDER BY o.commit_no`, after, through)
	if err != nil {
		return nil, fmt.Errorf("scan published outbox window: %w", err)
	}
	defer rows.Close()
	result := make([]Job, 0)
	for rows.Next() {
		job := Job{State: "published"}
		if err := rows.Scan(&job.Commit, &job.EventID, &job.Attempts, &job.PublishedAt); err != nil {
			return nil, fmt.Errorf("decode published outbox row: %w", err)
		}
		result = append(result, job)
	}
	return result, rows.Err()
}

func (p *Primary) ReplayActions(ctx context.Context, id string) ([]ReplayAction, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT commit_no,original_attempt,original_published_at,scheduled_at
		FROM replay_actions WHERE request_id=$1 ORDER BY commit_no`, id)
	if err != nil {
		return nil, fmt.Errorf("query replay action history: %w", err)
	}
	defer rows.Close()
	actions := make([]ReplayAction, 0)
	for rows.Next() {
		var action ReplayAction
		err := rows.Scan(&action.Commit, &action.OriginalAttempt, &action.OriginalPublishedAt, &action.ScheduledAt)
		if err != nil {
			return nil, fmt.Errorf("decode replay action: %w", err)
		}
		actions = append(actions, action)
	}
	return actions, rows.Err()
}

func (p *Primary) ReopenPublication(ctx context.Context, request ReplayRequest, job Job) (bool, error) {
	if job.PublishedAt == nil || job.Commit <= request.After || job.Commit > request.Through {
		return false, fmt.Errorf("%w: replay job outside request", identity.ErrInvalid)
	}
	// Row comparison fences a stale observation from a completed publication.
	// Scheduling and the journal entry commit together.
	var commit int64
	err := p.pool.QueryRow(ctx, `
		WITH reopened AS (
			UPDATE publish_outbox o SET state='ready',published_at=NULL,
				available_at=clock_timestamp(),last_error='operator replay'
			WHERE o.commit_no=$2 AND o.state='published' AND o.attempts=$3
				AND o.published_at=$4
				AND NOT EXISTS (SELECT 1 FROM replay_actions h
					WHERE h.request_id=$1 AND h.commit_no=$2)
			RETURNING o.commit_no
		)
		INSERT INTO replay_actions(request_id,commit_no,original_attempt,original_published_at)
		SELECT $1,commit_no,$3,$4 FROM reopened RETURNING commit_no`,
		request.ID, job.Commit, job.Attempts, *job.PublishedAt).Scan(&commit)
	if err == pgx.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("schedule replay for commit %d: %w", job.Commit, err)
	}
	return true, nil
}
