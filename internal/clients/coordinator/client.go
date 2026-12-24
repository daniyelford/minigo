package coordinator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"minigo/internal/coordinator"
	"net/http"
	"net/url"
	"strings"
	"time"
)

var (
	ErrInvalidBaseURL = errors.New("invalid coordinator base URL")
	ErrNilHTTPClient  = errors.New("HTTP client is required")
)

const defaultTimeout = 15 * time.Second

// Client communicates with the Coordinator HTTP API.
type Client struct {
	baseURL    *url.URL
	httpClient *http.Client
}

// NewClient creates a Coordinator HTTP client.
func NewClient(baseURL string, httpClient *http.Client) (*Client, error) {
	baseURL = strings.TrimSpace(baseURL)

	if baseURL == "" {
		return nil, ErrInvalidBaseURL
	}

	parsedURL, err := url.Parse(baseURL)
	if err != nil {
		return nil, ErrInvalidBaseURL
	}

	if parsedURL.Scheme != "http" && parsedURL.Scheme != "https" {
		return nil, ErrInvalidBaseURL
	}

	if parsedURL.Host == "" ||
		parsedURL.User != nil ||
		parsedURL.RawQuery != "" ||
		parsedURL.Fragment != "" {
		return nil, ErrInvalidBaseURL
	}

	parsedURL.Path = strings.TrimRight(parsedURL.Path, "/")

	if httpClient == nil {
		httpClient = &http.Client{
			Timeout: defaultTimeout,
		}
	}

	return &Client{
		baseURL:    parsedURL,
		httpClient: httpClient,
	}, nil
}

// HTTPError represents a non-successful HTTP response.
type HTTPError struct {
	StatusCode int
	Message    string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf(
		"coordinator API returned status %d: %s",
		e.StatusCode,
		e.Message,
	)
}

// endpoint builds an API URL while preserving nested object keys.
func (c *Client) endpoint(path string) string {
	result := *c.baseURL

	result.Path = strings.TrimRight(c.baseURL.Path, "/") + "/" +
		strings.TrimLeft(path, "/")

	result.RawPath = ""

	return result.String()
}

// do sends an HTTP request and optionally decodes its JSON response.
func (c *Client) do(
	ctx context.Context,
	method string,
	path string,
	body any,
	headers http.Header,
	result any,
) error {
	var requestBody io.Reader

	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("encode coordinator request: %w", err)
		}

		requestBody = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(
		ctx,
		method,
		c.endpoint(path),
		requestBody,
	)
	if err != nil {
		return fmt.Errorf("create coordinator request: %w", err)
	}

	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	for key, values := range headers {
		for _, value := range values {
			req.Header.Add(key, value)
		}
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("send coordinator request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < http.StatusOK ||
		resp.StatusCode >= http.StatusMultipleChoices {

		message, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))

		return &HTTPError{
			StatusCode: resp.StatusCode,
			Message:    strings.TrimSpace(string(message)),
		}
	}

	if result == nil {
		_, err := io.Copy(io.Discard, resp.Body)
		if err != nil {
			return fmt.Errorf("read coordinator response: %w", err)
		}
		return nil
	}

	if err := json.NewDecoder(resp.Body).Decode(result); err != nil {
		return fmt.Errorf("decode coordinator response: %w", err)
	}

	return nil
}

var _ interface {
	Reserve(
		ctx context.Context,
		objectKey string,
		requiredBytes int64,
		replicas int,
	) (coordinator.Reservation, []coordinator.Node, error)

	CommitReservation(
		ctx context.Context,
		id string,
	) (coordinator.Reservation, error)

	CancelReservation(ctx context.Context, id string) error
} = (*Client)(nil)
