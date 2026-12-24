package middleware

import (
	"net/http"
	"net/http/httptest"
	"regexp"
	"testing"
)

func TestRequestIDGeneratesID(t *testing.T) {
	handler := RequestID(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/", nil)

	handler.ServeHTTP(response, request)

	requestID := response.Header().Get(RequestIDHeader)

	if !regexp.MustCompile(`^[a-f0-9]{32}$`).MatchString(requestID) {
		t.Fatalf("invalid request ID: %q", requestID)
	}

	if response.Code != http.StatusNoContent {
		t.Fatalf("expected status 204, got %d", response.Code)
	}
}

func TestRequestIDPreservesExistingID(t *testing.T) {
	const expectedID = "0123456789abcdef0123456789abcdef"

	handler := RequestID(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/", nil)
	request.Header.Set(RequestIDHeader, expectedID)

	handler.ServeHTTP(response, request)

	if got := response.Header().Get(RequestIDHeader); got != expectedID {
		t.Fatalf("expected request ID %q, got %q", expectedID, got)
	}
}

func TestRequestIDReplacesInvalidID(t *testing.T) {
	handler := RequestID(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/", nil)
	request.Header.Set(RequestIDHeader, "invalid-request-id")

	handler.ServeHTTP(response, request)

	requestID := response.Header().Get(RequestIDHeader)

	if !regexp.MustCompile(`^[a-f0-9]{32}$`).MatchString(requestID) {
		t.Fatalf("invalid generated request ID: %q", requestID)
	}

	if requestID == "invalid-request-id" {
		t.Fatal("invalid client request ID was preserved")
	}
}
func TestRequestIDAvailableInContext(t *testing.T) {
	const expectedID = "0123456789abcdef0123456789abcdef"

	handler := RequestID(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := RequestIDFromContext(r.Context())

		if got != expectedID {
			t.Errorf("expected request ID %q in context, got %q", expectedID, got)
		}

		w.WriteHeader(http.StatusNoContent)
	}))

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/", nil)
	request.Header.Set(RequestIDHeader, expectedID)

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusNoContent {
		t.Fatalf("expected status 204, got %d", response.Code)
	}
}
func TestRequestIDGeneratedAvailableInContext(t *testing.T) {
	var contextID string

	handler := RequestID(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		contextID = RequestIDFromContext(r.Context())
		w.WriteHeader(http.StatusNoContent)
	}))

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/", nil)

	handler.ServeHTTP(response, request)

	headerID := response.Header().Get(RequestIDHeader)

	if headerID == "" {
		t.Fatal("expected request ID header to be set")
	}

	if contextID != headerID {
		t.Fatalf("expected context ID %q to match header ID %q", contextID, headerID)
	}

	if !isValidRequestID(contextID) {
		t.Fatalf("expected a valid request ID, got %q", contextID)
	}
}
func TestRequestIDFromContextWithNil(t *testing.T) {
	got := RequestIDFromContext(nil)

	if got != "" {
		t.Fatalf("expected empty request ID for nil context, got %q", got)
	}
}
