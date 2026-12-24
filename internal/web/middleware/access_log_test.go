package middleware

import (
	"bytes"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAccessLogRecordsRequest(t *testing.T) {
	var output bytes.Buffer
	logger := log.New(&output, "", 0)

	handler := AccessLog(logger, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("created"))
	}))

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/objects/test.txt", nil)

	handler.ServeHTTP(response, request)

	got := output.String()

	expected := []string{
		"method=POST",
		"path=/objects/test.txt",
		"status=201",
		"bytes=7",
		"duration=",
	}

	for _, value := range expected {
		if !strings.Contains(got, value) {
			t.Errorf("expected log to contain %q, got %q", value, got)
		}
	}
}

func TestAccessLogUsesRequestID(t *testing.T) {
	var output bytes.Buffer
	logger := log.New(&output, "", 0)

	handler := RequestID(AccessLog(logger, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})))

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/health", nil)

	handler.ServeHTTP(response, request)

	if !strings.Contains(output.String(), "request_id=") {
		t.Fatalf("expected request ID in log, got %q", output.String())
	}
}

func TestAccessLogWithNilLogger(t *testing.T) {
	handler := AccessLog(nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/health", nil)

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusNoContent {
		t.Fatalf("expected status 204, got %d", response.Code)
	}
}
func TestAccessLogRecordsRecoveredPanic(t *testing.T) {
	var output bytes.Buffer
	logger := log.New(&output, "", 0)

	handler := AccessLog(
		logger,
		Recovery(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			panic("test panic")
		})),
	)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/test", nil)

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusInternalServerError {
		t.Fatalf("expected status 500, got %d", response.Code)
	}

	if !strings.Contains(output.String(), "status=500") {
		t.Fatalf("expected access log to contain status=500, got %q", output.String())
	}
}
func TestAccessLogDefaultsToStatusOK(t *testing.T) {
	var output bytes.Buffer
	logger := log.New(&output, "", 0)

	handler := AccessLog(logger, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/health", nil)

	handler.ServeHTTP(response, request)

	if !strings.Contains(output.String(), "status=200") {
		t.Fatalf("expected status=200 in access log, got %q", output.String())
	}

	if !strings.Contains(output.String(), "bytes=2") {
		t.Fatalf("expected bytes=2 in access log, got %q", output.String())
	}
}
func TestAccessLogSanitizesLogInjection(t *testing.T) {
	var output bytes.Buffer
	logger := log.New(&output, "", 0)

	handler := AccessLog(
		logger,
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		}),
	)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(
		http.MethodGet,
		"/test",
		nil,
	)
	request.URL.Path = "/test\r\nforged_log=true"
	handlerWithRequestID := RequestID(handler)
	handlerWithRequestID.ServeHTTP(response, request)

	got := output.String()

	if strings.Contains(got, "\nforged_log=true") {
		t.Fatalf("log injection detected: %q", got)
	}

	if strings.Count(got, "\n") != 1 {
		t.Fatalf("expected exactly one log line, got %q", got)
	}
}
func TestSanitizeLogValueReplacesControlCharacters(t *testing.T) {
	input := "hello\tworld\r\nforged\x00entry"
	got := sanitizeLogValue(input)

	expected := "hello world  forged entry"

	if got != expected {
		t.Fatalf("expected %q, got %q", expected, got)
	}
}
func TestAccessLogUsesRoutePattern(t *testing.T) {
	var output bytes.Buffer
	logger := log.New(&output, "", 0)

	mux := http.NewServeMux()
	mux.Handle("GET /objects/{key...}", AccessLog(
		logger,
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		}),
	))

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/objects/private/secret.txt", nil)

	mux.ServeHTTP(response, request)

	got := output.String()

	if !strings.Contains(got, "path=GET /objects/{key...}") {
		t.Fatalf("expected route pattern in log, got %q", got)
	}

	if strings.Contains(got, "private/secret.txt") {
		t.Fatalf("object key leaked into log: %q", got)
	}
}
