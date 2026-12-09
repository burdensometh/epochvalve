package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"epochvalve/internal/control"
	"epochvalve/internal/identity"
	"epochvalve/internal/ledger"
)

type Client struct {
	base *url.URL
	http *http.Client
}

func NewClient(address string) (*Client, error) {
	parsed, err := url.Parse(address)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") ||
		parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, errors.New("gateway address must be an HTTP origin without credentials")
	}
	if parsed.Path != "" && parsed.Path != "/" {
		return nil, errors.New("gateway address must not contain a path prefix")
	}
	client := &http.Client{
		Timeout: 14 * time.Second,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return &Client{base: parsed, http: client}, nil
}

type HTTPError struct {
	Status  int
	Code    string
	Message string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("gateway HTTP %d (%s): %s", e.Status, e.Code, e.Message)
}

func (e *HTTPError) Retryable() bool {
	return e.Status == http.StatusServiceUnavailable || e.Status == http.StatusGatewayTimeout ||
		e.Status == http.StatusTooManyRequests
}

func (c *Client) call(ctx context.Context, method, path string, input, out any) error {
	endpoint := c.base.JoinPath(path)
	var body io.Reader
	if input != nil {
		raw, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	request, err := http.NewRequestWithContext(ctx, method, endpoint.String(), body)
	if err != nil {
		return err
	}
	if input != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	request.Header.Set("Accept", "application/json")
	response, err := c.http.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		var detail problem
		err := json.NewDecoder(io.LimitReader(response.Body, 16<<10)).Decode(&detail)
		if err != nil {
			detail = problem{Code: "http_status", Message: response.Status}
		}
		return &HTTPError{Status: response.StatusCode, Code: detail.Code, Message: detail.Message}
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(out); err != nil {
		return fmt.Errorf("decode gateway response: %w", err)
	}
	return nil
}

type SubmitResult struct {
	Events     []ledger.Admission `json:"events"`
	Created    int                `json:"created"`
	Duplicates int                `json:"duplicates"`
}

// HeldEvent mirrors one parked frame in a 202 held batch response.
type HeldEvent struct {
	Device    identity.Device `json:"device"`
	Boot      string          `json:"boot"`
	Sequence  int64           `json:"sequence"`
	BatchID   int64           `json:"batch_id"`
	Position  int             `json:"position"`
	State     string          `json:"state"`
	Digest    string          `json:"digest"`
	Duplicate bool            `json:"duplicate"`
}

// HeldResult describes a batch that is waiting for its boot registration. It
// is not part of formal history until the corresponding registration claims it.
type HeldResult struct {
	State      string      `json:"state"`
	Events     []HeldEvent `json:"events"`
	Held       int         `json:"held"`
	Duplicates int         `json:"duplicates"`
}

// Submit admits a batch when its boots are registered, or parks it when every
// boot is still unknown. The returned Held flag distinguishes the two; callers
// that only consume admitted frames should inspect it before reading Events.
func (c *Client) Submit(ctx context.Context, frames []identity.Frame) (SubmitResult, HeldResult, bool, error) {
	// The two response shapes share "state" and "events"; decode those first
	// and count from the decoded entries rather than relying on shape-specific
	// fields, since decoding rejects unknown fields.
	var envelope struct {
		State  string            `json:"state"`
		Events []json.RawMessage `json:"events"`
	}
	if err := c.call(ctx, http.MethodPost, "v1/events/batch", batchRequest{Events: frames}, &envelope); err != nil {
		return SubmitResult{}, HeldResult{}, false, err
	}
	if len(envelope.Events) != len(frames) {
		return SubmitResult{}, HeldResult{}, false, errors.New("gateway did not acknowledge the entire batch")
	}
	if envelope.State == ledger.UnclaimedHeld {
		held := HeldResult{State: envelope.State, Events: make([]HeldEvent, 0, len(envelope.Events))}
		for _, entry := range envelope.Events {
			var event HeldEvent
			if err := json.Unmarshal(entry, &event); err != nil {
				return SubmitResult{}, HeldResult{}, false, fmt.Errorf("decode held frame: %w", err)
			}
			held.Events = append(held.Events, event)
			held.Held++
			if event.Duplicate {
				held.Duplicates++
			}
		}
		return SubmitResult{}, held, true, nil
	}

	result := SubmitResult{Events: make([]ledger.Admission, 0, len(envelope.Events))}
	for i, entry := range envelope.Events {
		var event ledger.Admission
		if err := json.Unmarshal(entry, &event); err != nil {
			return SubmitResult{}, HeldResult{}, false, fmt.Errorf("decode admitted frame: %w", err)
		}
		frame := frames[i]
		if frame.Device != event.Device || frame.Sequence != event.Sequence {
			return SubmitResult{}, HeldResult{}, false, fmt.Errorf("gateway returned a different identity at batch position %d", i)
		}
		result.Events = append(result.Events, event)
		if event.Duplicate {
			result.Duplicates++
		} else {
			result.Created++
		}
	}
	return result, HeldResult{}, false, nil
}

type Status struct {
	Route     control.State           `json:"route"`
	Transport ledger.OutboxStats      `json:"transport"`
	Unclaimed ledger.UnclaimedSummary `json:"unclaimed"`
	Metrics   map[string]uint64       `json:"metrics"`
}

func (c *Client) Status(ctx context.Context) (Status, error) {
	var result Status
	if err := c.call(ctx, http.MethodGet, "v1/routes", nil, &result.Route); err != nil {
		return Status{}, err
	}
	var transport struct {
		ledger.OutboxStats
		Unclaimed ledger.UnclaimedSummary `json:"unclaimed"`
	}
	if err := c.call(ctx, http.MethodGet, "v1/transport/status", nil, &transport); err != nil {
		return Status{}, err
	}
	result.Transport = transport.OutboxStats
	result.Unclaimed = transport.Unclaimed
	err := c.call(ctx, http.MethodGet, "metrics", nil, &result.Metrics)
	return result, err
}

func ReadFrame(line []byte) (identity.Frame, error) {
	var frame identity.Frame
	reader := json.NewDecoder(bytes.NewReader(line))
	reader.DisallowUnknownFields()
	if err := reader.Decode(&frame); err != nil {
		return identity.Frame{}, fmt.Errorf("decode sample row: %w", err)
	}
	if err := reader.Decode(new(any)); err != io.EOF {
		return identity.Frame{}, errors.New("trailing content after sample row")
	}
	return frame, frame.Validate()
}

func Retryable(err error) bool {
	var httpError *HTTPError
	if errors.As(err, &httpError) {
		return httpError.Retryable()
	}
	var requestError *url.Error
	return errors.As(err, &requestError) && !strings.Contains(requestError.Op, "parse")
}
