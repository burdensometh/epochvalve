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

func (c *Client) Submit(ctx context.Context, frames []identity.Frame) (SubmitResult, error) {
	var result SubmitResult
	err := c.call(ctx, http.MethodPost, "v1/events/batch", batchRequest{Events: frames}, &result)
	if err != nil {
		return SubmitResult{}, err
	}
	if len(result.Events) != len(frames) || result.Created+result.Duplicates != len(frames) {
		return SubmitResult{}, errors.New("gateway did not acknowledge the entire batch")
	}
	for i, frame := range frames {
		accepted := result.Events[i]
		if frame.Device != accepted.Device || frame.Sequence != accepted.Sequence {
			return SubmitResult{}, fmt.Errorf("gateway returned a different identity at batch position %d", i)
		}
	}
	return result, nil
}

type Status struct {
	Route     control.State      `json:"route"`
	Transport ledger.OutboxStats `json:"transport"`
	Metrics   map[string]uint64  `json:"metrics"`
}

func (c *Client) Status(ctx context.Context) (Status, error) {
	var result Status
	if err := c.call(ctx, http.MethodGet, "v1/routes", nil, &result.Route); err != nil {
		return Status{}, err
	}
	if err := c.call(ctx, http.MethodGet, "v1/transport/status", nil, &result.Transport); err != nil {
		return Status{}, err
	}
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
