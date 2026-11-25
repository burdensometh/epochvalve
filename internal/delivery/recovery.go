package delivery

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"

	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
)

var replayIDPattern = regexp.MustCompile("^[a-z0-9][a-z0-9.-]{0,63}$")

type Recovery struct {
	Primary *ledger.Primary
	Target  *ledger.Target
}

type ReplayInput struct {
	ID      string `json:"id"`
	After   int64  `json:"after"`
	Through int64  `json:"through"`
	Reason  string `json:"reason"`
	Apply   bool   `json:"apply"`
}

type ReplayResult struct {
	Request   ledger.ReplayRequest  `json:"request"`
	Apply     bool                  `json:"apply"`
	Published int                   `json:"published"`
	Delivered int                   `json:"delivered"`
	Planned   []ledger.Reference    `json:"planned"`
	Actions   []ledger.ReplayAction `json:"actions"`
}

func validateReplay(input ReplayInput) error {
	if !replayIDPattern.MatchString(input.ID) {
		return fmt.Errorf("%w: malformed replay id", identity.ErrInvalid)
	}
	if input.After < 0 || input.Through < input.After || input.Through-input.After > 1024 {
		return fmt.Errorf("%w: replay window must contain at most 1024 commits", identity.ErrInvalid)
	}
	if len(input.Reason) > 512 || strings.TrimSpace(input.Reason) == "" ||
		strings.ContainsRune(input.Reason, 0) || !utf8.ValidString(input.Reason) {
		return fmt.Errorf("%w: invalid replay reason", identity.ErrInvalid)
	}
	return nil
}

func (r Recovery) Run(ctx context.Context, input ReplayInput) (ReplayResult, error) {
	if err := validateReplay(input); err != nil {
		return ReplayResult{}, err
	}
	watermark, err := r.Primary.Watermark(ctx)
	if err != nil {
		return ReplayResult{}, err
	}
	if input.Through > watermark {
		return ReplayResult{}, fmt.Errorf("%w: replay extends beyond accepted facts", identity.ErrInvalid)
	}
	request := ledger.ReplayRequest{
		ID: input.ID, After: input.After, Through: input.Through, Reason: input.Reason,
	}
	result := ReplayResult{Request: request, Apply: input.Apply, Planned: []ledger.Reference{},
		Actions: []ledger.ReplayAction{}}
	published, err := r.Primary.PublishedWindow(ctx, input.After, input.Through)
	if err != nil {
		return ReplayResult{}, err
	}
	target, err := r.Target.ReceiptRange(ctx, input.After, input.Through)
	if err != nil {
		return ReplayResult{}, err
	}
	if input.Apply {
		persisted, err := r.Primary.RecordReplay(ctx, request)
		if err != nil {
			return ReplayResult{}, err
		}
		result.Request = persisted
	}
	result.Published = len(published)
	seen := make(map[int64]string, len(target))
	for _, ref := range target {
		seen[ref.Commit] = ref.EventID
	}
	for _, job := range published {
		if seen[job.Commit] == job.EventID {
			result.Delivered++
			continue
		}
		result.Planned = append(result.Planned, job.Reference)
		if input.Apply {
			if _, err := r.Primary.ReopenPublication(ctx, request, job); err != nil {
				return ReplayResult{}, err
			}
		}
	}
	if input.Apply {
		result.Actions, err = r.Primary.ReplayActions(ctx, request.ID)
		if err != nil {
			return ReplayResult{}, err
		}
	}
	return result, nil
}

func (r Recovery) Status(ctx context.Context, id string) (ReplayResult, error) {
	if !replayIDPattern.MatchString(id) {
		return ReplayResult{}, fmt.Errorf("%w: malformed replay id", identity.ErrInvalid)
	}
	request, err := r.Primary.Replay(ctx, id)
	if err != nil {
		return ReplayResult{}, err
	}
	actions, err := r.Primary.ReplayActions(ctx, id)
	if err != nil {
		return ReplayResult{}, err
	}
	return ReplayResult{Request: request, Apply: true, Actions: actions, Planned: []ledger.Reference{}}, nil
}
