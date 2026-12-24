package routes

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	objectservice "minigo/internal/services/object"
	"minigo/pkg/storage"
)

type mockObjectService struct {
	downloadedKey string
	uploadedKey   string
	deletedKey    string
	stattedKey    string
}

var _ objectservice.Service = (*mockObjectService)(nil)

func (m *mockObjectService) Upload(
	ctx context.Context,
	key string,
	size int64,
	metadata storage.ObjectMetadata,
	source io.Reader,
) (storage.ObjectInfo, error) {
	m.uploadedKey = key

	return storage.ObjectInfo{
		Key:  key,
		Size: size,
	}, nil
}

func (m *mockObjectService) Delete(
	ctx context.Context,
	key string,
) error {
	m.deletedKey = key
	return nil
}

func (m *mockObjectService) Stat(
	ctx context.Context,
	key string,
) (storage.ObjectInfo, error) {
	m.stattedKey = key

	return storage.ObjectInfo{
		Key:         key,
		Filename:    "recording.wav",
		ContentType: "audio/wav",
		Size:        20,
	}, nil
}

func (m *mockObjectService) Download(
	ctx context.Context,
	key string,
) (io.ReadCloser, storage.ObjectInfo, error) {
	m.downloadedKey = key

	return io.NopCloser(strings.NewReader("test object content")), storage.ObjectInfo{
		Key:         key,
		Filename:    "recording.wav",
		ContentType: "audio/wav",
		Size:        20,
	}, nil
}
func TestNewRejectsNilObjectService(t *testing.T) {
	handler, err := New(nil)

	if err != ErrNilObjectService {
		t.Fatalf("expected ErrNilObjectService, got %v", err)
	}

	if handler != nil {
		t.Fatal("expected nil handler")
	}
}

func TestHealthEndpoint(t *testing.T) {
	handler, err := New(&mockObjectService{})
	if err != nil {
		t.Fatalf("create router: %v", err)
	}

	request := httptest.NewRequest(http.MethodGet, "/health", nil)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d",
			http.StatusOK, response.Code)
	}

	if got := response.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("unexpected Content-Type: %q", got)
	}

	if got := response.Body.String(); got != `{"status":"ok"}` {
		t.Fatalf("unexpected response body: %q", got)
	}
}
func TestObjectDownloadRoute(t *testing.T) {
	const objectKey = "audio/calls/recording.wav"

	mock := &mockObjectService{}

	handler, err := New(mock)
	if err != nil {
		t.Fatalf("create router: %v", err)
	}

	request := httptest.NewRequest(
		http.MethodGet,
		"/objects/"+objectKey,
		nil,
	)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d: %s",
			http.StatusOK, response.Code, response.Body.String())
	}

	if mock.downloadedKey != objectKey {
		t.Fatalf("expected key %q, got %q", objectKey, mock.downloadedKey)
	}

	if got := response.Body.String(); got != "test object content" {
		t.Fatalf("unexpected body: %q", got)
	}
}
func TestRouterAddsRequestID(t *testing.T) {
	handler, err := New(&mockObjectService{})
	if err != nil {
		t.Fatalf("create router: %v", err)
	}

	request := httptest.NewRequest(http.MethodGet, "/health", nil)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	requestID := response.Header().Get("X-Request-ID")

	if len(requestID) != 32 {
		t.Fatalf("expected 32-character request ID, got %q", requestID)
	}

	if response.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", response.Code)
	}
}
func TestRouterAddsRequestIDToResponse(t *testing.T) {
	handler, err := New(&mockObjectService{})
	if err != nil {
		t.Fatalf("create router: %v", err)
	}

	request := httptest.NewRequest(http.MethodGet, "/health", nil)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	requestID := response.Header().Get("X-Request-ID")

	if len(requestID) != 32 {
		t.Fatalf("expected 32-character request ID, got %q", requestID)
	}
}
