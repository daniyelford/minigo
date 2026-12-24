package controllers

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	objectservice "minigo/internal/services/object"
	"minigo/pkg/storage"
)

type mockObjectService struct {
	uploadFunc   func(context.Context, string, int64, storage.ObjectMetadata, io.Reader) (storage.ObjectInfo, error)
	downloadFunc func(context.Context, string) (io.ReadCloser, storage.ObjectInfo, error)
	deleteFunc   func(context.Context, string) error
	statFunc     func(context.Context, string) (storage.ObjectInfo, error)
}

func (m *mockObjectService) Upload(
	ctx context.Context,
	key string,
	size int64,
	metadata storage.ObjectMetadata,
	source io.Reader,
) (storage.ObjectInfo, error) {
	return m.uploadFunc(ctx, key, size, metadata, source)
}

func (m *mockObjectService) Download(
	ctx context.Context,
	key string,
) (io.ReadCloser, storage.ObjectInfo, error) {
	return m.downloadFunc(ctx, key)
}

func (m *mockObjectService) Delete(ctx context.Context, key string) error {
	return m.deleteFunc(ctx, key)
}

func (m *mockObjectService) Stat(
	ctx context.Context,
	key string,
) (storage.ObjectInfo, error) {
	return m.statFunc(ctx, key)
}

func TestNewObjectControllerRejectsNilService(t *testing.T) {
	controller, err := NewObjectController(nil)

	if controller != nil {
		t.Fatal("expected nil controller")
	}

	if err == nil {
		t.Fatal("expected an error for nil service")
	}
}

func TestNewObjectControllerAcceptsService(t *testing.T) {
	mock := &mockObjectService{
		uploadFunc: func(context.Context, string, int64, storage.ObjectMetadata, io.Reader) (storage.ObjectInfo, error) {
			return storage.ObjectInfo{}, nil
		},
		downloadFunc: func(context.Context, string) (io.ReadCloser, storage.ObjectInfo, error) {
			return nil, storage.ObjectInfo{}, nil
		},
		deleteFunc: func(context.Context, string) error {
			return nil
		},
		statFunc: func(context.Context, string) (storage.ObjectInfo, error) {
			return storage.ObjectInfo{}, nil
		},
	}

	controller, err := NewObjectController(mock)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if controller == nil {
		t.Fatal("expected controller")
	}
}

func TestObjectControllerUpload(t *testing.T) {
	const (
		objectKey = "audio/calls/recording.wav"
		content   = "test audio content"
	)

	var (
		receivedKey      string
		receivedSize     int64
		receivedMetadata storage.ObjectMetadata
		receivedContent  string
	)

	mock := &mockObjectService{
		uploadFunc: func(
			_ context.Context,
			key string,
			size int64,
			metadata storage.ObjectMetadata,
			source io.Reader,
		) (storage.ObjectInfo, error) {
			receivedKey = key
			receivedSize = size
			receivedMetadata = metadata

			data, err := io.ReadAll(source)
			if err != nil {
				return storage.ObjectInfo{}, err
			}

			receivedContent = string(data)

			return storage.ObjectInfo{
				Key:         key,
				Filename:    metadata.Filename,
				ContentType: metadata.ContentType,
				Size:        size,
			}, nil
		},
	}

	controller, err := NewObjectController(mock)
	if err != nil {
		t.Fatalf("create controller: %v", err)
	}

	request := httptest.NewRequest(
		http.MethodPut,
		"/objects/"+objectKey,
		strings.NewReader(content),
	)
	request.SetPathValue("key", objectKey)
	request.Header.Set("X-Filename", "recording.wav")
	request.Header.Set("Content-Type", "audio/wav")

	recorder := httptest.NewRecorder()

	controller.Upload(recorder, request)

	if recorder.Code != http.StatusCreated {
		t.Fatalf("expected status %d, got %d: %s",
			http.StatusCreated,
			recorder.Code,
			recorder.Body.String(),
		)
	}

	if receivedKey != objectKey {
		t.Errorf("expected key %q, got %q", objectKey, receivedKey)
	}

	if receivedSize != int64(len(content)) {
		t.Errorf("expected size %d, got %d", len(content), receivedSize)
	}

	if receivedMetadata.Filename != "recording.wav" {
		t.Errorf("unexpected filename: %q", receivedMetadata.Filename)
	}

	if receivedMetadata.ContentType != "audio/wav" {
		t.Errorf("unexpected content type: %q", receivedMetadata.ContentType)
	}

	if receivedContent != content {
		t.Errorf("expected content %q, got %q", content, receivedContent)
	}

	if !bytes.Contains(recorder.Body.Bytes(), []byte(objectKey)) {
		t.Error("response does not contain object key")
	}
}
func TestObjectControllerDownload(t *testing.T) {
	const objectKey = "audio/calls/recording.wav"
	const content = "test audio content"

	mock := &mockObjectService{
		downloadFunc: func(
			_ context.Context,
			key string,
		) (io.ReadCloser, storage.ObjectInfo, error) {
			if key != objectKey {
				t.Errorf("expected key %q, got %q", objectKey, key)
			}

			return io.NopCloser(strings.NewReader(content)), storage.ObjectInfo{
				Key:          objectKey,
				Filename:     "recording.wav",
				ContentType:  "audio/wav",
				Size:         int64(len(content)),
				Checksum:     "test-checksum",
				LastModified: time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC),
			}, nil
		},
	}

	controller, err := NewObjectController(mock)
	if err != nil {
		t.Fatalf("create controller: %v", err)
	}

	request := httptest.NewRequest(
		http.MethodGet,
		"/objects/"+objectKey,
		nil,
	)
	request.SetPathValue("key", objectKey)

	recorder := httptest.NewRecorder()

	controller.Download(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d",
			http.StatusOK, recorder.Code)
	}

	if recorder.Body.String() != content {
		t.Errorf("expected body %q, got %q", content, recorder.Body.String())
	}

	if got := recorder.Header().Get("Content-Type"); got != "audio/wav" {
		t.Errorf("unexpected Content-Type: %q", got)
	}

	if got := recorder.Header().Get("Content-Length"); got != strconv.Itoa(len(content)) {
		t.Errorf("unexpected Content-Length: %q", got)
	}

	if got := recorder.Header().Get("X-Checksum-SHA256"); got != "test-checksum" {
		t.Errorf("unexpected checksum: %q", got)
	}

	if got := recorder.Header().Get("Content-Disposition"); !strings.Contains(got, "recording.wav") {
		t.Errorf("unexpected Content-Disposition: %q", got)
	}
}
func TestObjectControllerStat(t *testing.T) {
	const objectKey = "audio/calls/recording.wav"

	mock := &mockObjectService{
		statFunc: func(
			_ context.Context,
			key string,
		) (storage.ObjectInfo, error) {
			if key != objectKey {
				t.Errorf("expected key %q, got %q", objectKey, key)
			}

			return storage.ObjectInfo{
				Key:         objectKey,
				Filename:    "recording.wav",
				ContentType: "audio/wav",
				Size:        1024,
				Checksum:    "test-checksum",
			}, nil
		},
	}

	controller, err := NewObjectController(mock)
	if err != nil {
		t.Fatalf("create controller: %v", err)
	}

	request := httptest.NewRequest(
		http.MethodHead,
		"/objects/"+objectKey,
		nil,
	)
	request.SetPathValue("key", objectKey)

	recorder := httptest.NewRecorder()

	controller.Stat(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d",
			http.StatusOK, recorder.Code)
	}

	if recorder.Body.Len() != 0 {
		t.Errorf("expected empty response body, got %q", recorder.Body.String())
	}

	if got := recorder.Header().Get("Content-Type"); got != "audio/wav" {
		t.Errorf("unexpected Content-Type: %q", got)
	}

	if got := recorder.Header().Get("Content-Length"); got != "1024" {
		t.Errorf("unexpected Content-Length: %q", got)
	}

	if got := recorder.Header().Get("X-Checksum-SHA256"); got != "test-checksum" {
		t.Errorf("unexpected checksum: %q", got)
	}
}
func TestObjectControllerDelete(t *testing.T) {
	const objectKey = "audio/calls/recording.wav"

	var receivedKey string

	mock := &mockObjectService{
		deleteFunc: func(
			_ context.Context,
			key string,
		) error {
			receivedKey = key
			return nil
		},
	}

	controller, err := NewObjectController(mock)
	if err != nil {
		t.Fatalf("create controller: %v", err)
	}

	request := httptest.NewRequest(
		http.MethodDelete,
		"/objects/"+objectKey,
		nil,
	)
	request.SetPathValue("key", objectKey)

	recorder := httptest.NewRecorder()

	controller.Delete(recorder, request)

	if recorder.Code != http.StatusNoContent {
		t.Fatalf(
			"expected status %d, got %d: %s",
			http.StatusNoContent,
			recorder.Code,
			recorder.Body.String(),
		)
	}

	if receivedKey != objectKey {
		t.Errorf("expected key %q, got %q", objectKey, receivedKey)
	}

	if recorder.Body.Len() != 0 {
		t.Errorf("expected empty response body, got %q", recorder.Body.String())
	}
}
func TestObjectControllerDoesNotWriteResponseWhenRequestIsCanceled(t *testing.T) {
	mock := &mockObjectService{
		downloadFunc: func(
			context.Context,
			string,
		) (io.ReadCloser, storage.ObjectInfo, error) {
			return nil, storage.ObjectInfo{}, context.Canceled
		},
	}

	controller, err := NewObjectController(mock)
	if err != nil {
		t.Fatalf("create controller: %v", err)
	}

	request := httptest.NewRequest(
		http.MethodGet,
		"/objects/test.txt",
		nil,
	)
	request.SetPathValue("key", "test.txt")

	recorder := httptest.NewRecorder()

	controller.Download(recorder, request)

	if recorder.Body.Len() != 0 {
		t.Fatalf("expected empty response body, got %q", recorder.Body.String())
	}

	if recorder.Result().Header.Get("Content-Type") != "" {
		t.Fatal("expected no response headers for canceled request")
	}
}
func TestWriteObjectErrorStatusMapping(t *testing.T) {
	tests := []struct {
		name           string
		err            error
		expectedStatus int
		expectResponse bool
	}{
		{
			name:           "storage node bad response",
			err:            errors.Join(objectservice.ErrStorageNodeBadResponse, errors.New("HTTP 404")),
			expectedStatus: http.StatusBadGateway,
			expectResponse: true,
		},
		{
			name:           "storage node metadata mismatch",
			err:            objectservice.ErrObjectMetadataMismatch,
			expectedStatus: http.StatusBadGateway,
			expectResponse: true,
		},
		{
			name:           "storage node offline",
			err:            objectservice.ErrStorageNodeOffline,
			expectedStatus: http.StatusServiceUnavailable,
			expectResponse: true,
		},
		{
			name:           "storage node unavailable",
			err:            objectservice.ErrStorageNodeUnavailable,
			expectedStatus: http.StatusServiceUnavailable,
			expectResponse: true,
		},
		{
			name:           "storage node timeout",
			err:            objectservice.ErrStorageNodeTimeout,
			expectedStatus: http.StatusGatewayTimeout,
			expectResponse: true,
		},
		{
			name:           "request deadline exceeded",
			err:            context.DeadlineExceeded,
			expectedStatus: http.StatusGatewayTimeout,
			expectResponse: true,
		},
		{
			name:           "deadline takes precedence over node error",
			err:            errors.Join(objectservice.ErrStorageNodeBadResponse, context.DeadlineExceeded),
			expectedStatus: http.StatusGatewayTimeout,
			expectResponse: true,
		},
		{
			name:           "cancellation takes precedence over node error",
			err:            errors.Join(objectservice.ErrStorageNodeBadResponse, context.Canceled),
			expectResponse: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()

			writeObjectError(recorder, tt.err)

			if !tt.expectResponse {
				if recorder.Body.Len() != 0 {
					t.Fatalf("expected empty body, got %q", recorder.Body.String())
				}

				if recorder.Header().Get("Content-Type") != "" {
					t.Fatal("expected no response headers")
				}

				return
			}

			if recorder.Code != tt.expectedStatus {
				t.Fatalf(
					"expected status %d, got %d: %s",
					tt.expectedStatus,
					recorder.Code,
					recorder.Body.String(),
				)
			}

			if got := recorder.Header().Get("Content-Type"); got != "application/json" {
				t.Errorf("expected application/json, got %q", got)
			}
		})
	}
}

var _ = (*mockObjectService)(nil)
