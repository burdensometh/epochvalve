package ledger

import (
	"context"
	"errors"
	"fmt"
	"time"
)

type Lease struct {
	Reference
	Digest   string
	Holder   string
	Attempts int
	Deadline time.Time
}

type Job struct {
	Reference
	State       string     `json:"state"`
	Attempts    int        `json:"attempts"`
	AvailableAt time.Time  `json:"available_at"`
	Deadline    *time.Time `json:"deadline,omitempty"`
	Holder      *string    `json:"holder,omitempty"`
	LastError   *string    `json:"last_error,omitempty"`
	PublishedAt *time.Time `json:"published_at,omitempty"`
}

func (p *Primary) Claim(ctx context.Context, holder string, limit int, ttl time.Duration) ([]Lease, error) {
	if holder == "" || limit < 1 || limit > 100 || ttl < time.Second || ttl > 5*time.Minute {
		return nil, errors.New("invalid outbox claim")
	}
	rows, err := p.pool.Query(ctx, `
		WITH candidates AS (
			SELECT commit_no FROM publish_outbox
			WHERE (state='ready' AND available_at<=clock_timestamp())
				OR (state='leased' AND deadline<=clock_timestamp())
			ORDER BY commit_no LIMIT $2 FOR UPDATE SKIP LOCKED
		), claimed AS (
			UPDATE publish_outbox o SET state='leased',holder=$1,
				deadline=clock_timestamp()+($3::bigint * interval '1 millisecond'),
				attempts=o.attempts+1
			FROM candidates c WHERE o.commit_no=c.commit_no
			RETURNING o.commit_no,o.attempts,o.deadline
		)
		SELECT c.commit_no,a.event_id,a.digest,c.attempts,c.deadline
		FROM claimed c JOIN admissions a USING (commit_no) ORDER BY c.commit_no`,
		holder, limit, ttl.Milliseconds())
	if err != nil {
		return nil, fmt.Errorf("claim outbox: %w", err)
	}
	defer rows.Close()
	jobs := make([]Lease, 0, limit)
	for rows.Next() {
		job := Lease{Holder: holder}
		if err := rows.Scan(&job.Commit, &job.EventID, &job.Digest, &job.Attempts, &job.Deadline); err != nil {
			return nil, fmt.Errorf("decode outbox lease: %w", err)
		}
		jobs = append(jobs, job)
	}
	return jobs, rows.Err()
}

func (p *Primary) Published(ctx context.Context, job Lease) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE publish_outbox SET state='published',holder=NULL,deadline=NULL,
			last_error=NULL,published_at=clock_timestamp()
		WHERE commit_no=$1 AND holder=$2 AND state='leased' AND attempts=$3`,
		job.Commit, job.Holder, job.Attempts)
	if err != nil {
		return fmt.Errorf("commit publish confirmation: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

func (p *Primary) Retry(ctx context.Context, job Lease, delay time.Duration, reason string) error {
	if delay < 0 || delay > time.Hour {
		return errors.New("invalid retry interval")
	}
	tag, err := p.pool.Exec(ctx, `
		UPDATE publish_outbox SET state='ready',holder=NULL,deadline=NULL,
			available_at=clock_timestamp()+($4::bigint * interval '1 millisecond'),
			last_error=left($5,512)
		WHERE commit_no=$1 AND holder=$2 AND state='leased' AND attempts=$3`,
		job.Commit, job.Holder, job.Attempts, delay.Milliseconds(), reason)
	if err != nil {
		return fmt.Errorf("reschedule outbox lease: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

type OutboxStats struct {
	Ready             int64  `json:"ready"`
	Delayed           int64  `json:"delayed"`
	Leased            int64  `json:"leased"`
	Expired           int64  `json:"expired"`
	Published         int64  `json:"published"`
	OldestOutstanding *int64 `json:"oldest_outstanding,omitempty"`
}

func (p *Primary) OutboxStats(ctx context.Context) (OutboxStats, error) {
	var stats OutboxStats
	err := p.pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE state='ready' AND available_at<=statement_timestamp()),
			count(*) FILTER (WHERE state='ready' AND available_at>statement_timestamp()),
			count(*) FILTER (WHERE state='leased' AND deadline>statement_timestamp()),
			count(*) FILTER (WHERE state='leased' AND deadline<=statement_timestamp()),
			count(*) FILTER (WHERE state='published'),
			min(commit_no) FILTER (WHERE state<>'published')
		FROM publish_outbox`).Scan(&stats.Ready, &stats.Delayed, &stats.Leased,
		&stats.Expired, &stats.Published, &stats.OldestOutstanding)
	if err != nil {
		return OutboxStats{}, fmt.Errorf("read outbox totals: %w", err)
	}
	return stats, nil
}

func (p *Primary) Jobs(ctx context.Context, after int64, state string, limit int) ([]Job, error) {
	if after < 0 || limit < 1 || limit > 100 {
		return nil, errors.New("invalid outbox page")
	}
	switch state {
	case "", "ready", "leased", "published":
	default:
		return nil, errors.New("invalid outbox state")
	}
	rows, err := p.pool.Query(ctx, `
		SELECT o.commit_no,a.event_id,o.state,o.attempts,o.available_at,o.deadline,
			o.holder,o.last_error,o.published_at
		FROM publish_outbox o JOIN admissions a USING (commit_no)
		WHERE o.commit_no>$1 AND ($2='' OR o.state=$2)
		ORDER BY o.commit_no LIMIT $3`, after, state, limit)
	if err != nil {
		return nil, fmt.Errorf("open outbox page: %w", err)
	}
	defer rows.Close()
	result := make([]Job, 0, limit)
	for rows.Next() {
		var job Job
		err := rows.Scan(&job.Commit, &job.EventID, &job.State, &job.Attempts, &job.AvailableAt,
			&job.Deadline, &job.Holder, &job.LastError, &job.PublishedAt)
		if err != nil {
			return nil, fmt.Errorf("decode outbox job: %w", err)
		}
		result = append(result, job)
	}
	return result, rows.Err()
}
