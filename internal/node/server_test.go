package node

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"minigo/internal/disk"
	"minigo/pkg/storage"
)

func newTestServer(t *testing.T) *Server {
	t.Helper()

	engine, err := disk.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := engine.Close(); err != nil {
			t.Errorf("close storage engine: %v", err)
		}
	})
	server, err := New(engine)
	if err != nil {
		t.Fatal(err)
	}

	return server
}

type observedBodyHandler struct {
	next http.Handler
	read chan struct{}
}
type observedReader struct {
	reader io.Reader
	once   sync.Once
	read   chan struct{}
}

func (h *observedBodyHandler) ServeHTTP(
	w http.ResponseWriter,
	r *http.Request,
) {
	r.Body = &observedReader{
		reader: r.Body,
		read:   h.read,
	}
	h.next.ServeHTTP(w, r)
}
func (r *observedReader) Close() error {
	if closer, ok := r.reader.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}
func (r *observedReader) Read(p []byte) (int, error) {
	r.once.Do(func() {
		close(r.read)
	})
	return r.reader.Read(p)
}

func TestHTTPServerShutdownWaitsForActiveUploadBeforeEngineClose(t *testing.T) {
	engine, err := disk.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	handler, err := New(engine)
	if err != nil {
		_ = engine.Close()
		t.Fatal(err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = engine.Close()
		t.Fatal(err)
	}

	bodyRead := make(chan struct{})

	httpServer := &http.Server{
		Handler: &observedBodyHandler{
			next: handler,
			read: bodyRead,
		},
	}

	pipeReader, pipeWriter := io.Pipe()

	// Centralized cleanup for every test exit path.
	t.Cleanup(func() {
		_ = pipeWriter.Close()
		_ = pipeReader.Close()
		_ = httpServer.Close()
		_ = engine.Close()
	})

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- httpServer.Serve(listener)
	}()

	client := &http.Client{
		Timeout: 5 * time.Second,
	}

	request, err := http.NewRequest(
		http.MethodPut,
		"http://"+listener.Addr().String()+"/objects/shutdown-test.txt",
		pipeReader,
	)
	if err != nil {
		t.Fatal(err)
	}

	request.ContentLength = -1
	request.Header.Set("X-Object-Filename", "shutdown-test.txt")
	request.Header.Set("Content-Type", "text/plain")
	request.Header.Set("X-Upload-ID", "shutdown-test")

	requestDone := make(chan error, 1)
	go func() {
		response, err := client.Do(request)
		if err != nil {
			requestDone <- err
			return
		}

		defer response.Body.Close()

		if response.StatusCode != http.StatusCreated {
			requestDone <- errors.New("unexpected upload status")
			return
		}

		requestDone <- nil
	}()

	select {
	case <-bodyRead:
	case <-time.After(5 * time.Second):
		t.Fatal("upload body was not read")
	}

	shutdownCtx, cancel := context.WithTimeout(
		context.Background(),
		100*time.Millisecond,
	)
	defer cancel()

	shutdownErr := httpServer.Shutdown(shutdownCtx)

	if !errors.Is(shutdownErr, context.DeadlineExceeded) {
		t.Fatalf(
			"expected shutdown deadline exceeded, got %v",
			shutdownErr,
		)
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- engine.Close()
	}()

	select {
	case err := <-closeDone:
		t.Fatalf("Engine.Close returned while upload was active: %v", err)

	case <-time.After(100 * time.Millisecond):
	}

	if _, err := pipeWriter.Write([]byte("test upload content")); err != nil {
		t.Fatalf("write upload body: %v", err)
	}

	if err := pipeWriter.Close(); err != nil {
		t.Fatalf("close upload writer: %v", err)
	}

	select {
	case err := <-requestDone:
		if err != nil {
			t.Fatalf("upload request failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("upload request did not finish")
	}

	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Engine.Close failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Engine.Close did not finish")
	}

	if err := httpServer.Close(); err != nil &&
		!errors.Is(err, http.ErrServerClosed) {
		t.Fatalf("HTTP server close failed: %v", err)
	}

	select {
	case err := <-serveDone:
		if !errors.Is(err, http.ErrServerClosed) {
			t.Fatalf("unexpected Serve result: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("HTTP Serve did not stop")
	}
}

func TestHealth(t *testing.T) {
	server := newTestServer(t)

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rec := httptest.NewRecorder()

	server.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, rec.Code)
	}
}
func TestObjectLifecycle(t *testing.T) {
	server := newTestServer(t)

	path := "/objects/folder%2Fhello.txt"
	content := "Hello minigo!"

	putReq := httptest.NewRequest(http.MethodPut, path, strings.NewReader(content))
	putRec := httptest.NewRecorder()
	server.ServeHTTP(putRec, putReq)

	if putRec.Code != http.StatusCreated {
		t.Fatalf("PUT: expected %d, got %d: %s",
			http.StatusCreated, putRec.Code, putRec.Body.String())
	}

	var putInfo struct {
		Key      string `json:"key"`
		Size     int64  `json:"size"`
		Checksum string `json:"checksum"`
	}

	if err := json.Unmarshal(putRec.Body.Bytes(), &putInfo); err != nil {
		t.Fatalf("decode PUT response: %v", err)
	}

	if putInfo.Size != int64(len(content)) {
		t.Fatalf("unexpected object size: %d", putInfo.Size)
	}

	if len(putInfo.Checksum) != 64 {
		t.Fatalf("expected SHA256 checksum in PUT response, got %q", putInfo.Checksum)
	}

	getReq := httptest.NewRequest(http.MethodGet, path, nil)
	getRec := httptest.NewRecorder()
	server.ServeHTTP(getRec, getReq)

	if getRec.Code != http.StatusOK {
		t.Fatalf("GET: expected %d, got %d",
			http.StatusOK, getRec.Code)
	}

	if got := getRec.Body.String(); got != content {
		t.Fatalf("unexpected content: %q", got)
	}

	if getRec.Header().Get("Content-Length") != strconv.Itoa(len(content)) {
		t.Fatalf("unexpected Content-Length: %q",
			getRec.Header().Get("Content-Length"))
	}

	if len(getRec.Header().Get("X-Checksum-SHA256")) != 64 {
		t.Fatal("expected SHA256 checksum header")
	}

	headReq := httptest.NewRequest(http.MethodHead, path, nil)
	headRec := httptest.NewRecorder()
	server.ServeHTTP(headRec, headReq)

	if headRec.Code != http.StatusOK {
		t.Fatalf("HEAD: expected %d, got %d",
			http.StatusOK, headRec.Code)
	}

	deleteReq := httptest.NewRequest(http.MethodDelete, path, nil)
	deleteRec := httptest.NewRecorder()
	server.ServeHTTP(deleteRec, deleteReq)

	if deleteRec.Code != http.StatusNoContent {
		t.Fatalf("DELETE: expected %d, got %d",
			http.StatusNoContent, deleteRec.Code)
	}

	checkReq := httptest.NewRequest(http.MethodGet, path, nil)
	checkRec := httptest.NewRecorder()
	server.ServeHTTP(checkRec, checkReq)

	if checkRec.Code != http.StatusNotFound {
		t.Fatalf("expected %d after delete, got %d",
			http.StatusNotFound, checkRec.Code)
	}

}
func TestObjectAlreadyExists(t *testing.T) {
	server := newTestServer(t)

	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(
			http.MethodPut,
			"/objects/test.txt",
			strings.NewReader("data"),
		)
		rec := httptest.NewRecorder()
		server.ServeHTTP(rec, req)

		expected := http.StatusCreated
		if i == 1 {
			expected = http.StatusConflict
		}

		if rec.Code != expected {
			t.Fatalf("attempt %d: expected %d, got %d",
				i+1, expected, rec.Code)
		}
	}
}
func TestObjectInvalidMethod(t *testing.T) {
	server := newTestServer(t)

	req := httptest.NewRequest(http.MethodPost, "/objects/test.txt", nil)
	rec := httptest.NewRecorder()

	server.ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected %d, got %d",
			http.StatusMethodNotAllowed, rec.Code)
	}
}
func TestObjectNotFound(t *testing.T) {
	server := newTestServer(t)

	req := httptest.NewRequest(http.MethodGet, "/objects/missing.txt", nil)
	rec := httptest.NewRecorder()

	server.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected %d, got %d",
			http.StatusNotFound, rec.Code)
	}
}
func TestWriteStorageErrorDoesNotWriteResponseWhenRequestIsCanceled(t *testing.T) {
	recorder := httptest.NewRecorder()
	server := newTestServer(t)
	server.writeStorageError(recorder, context.Canceled)

	if recorder.Body.Len() != 0 {
		t.Fatalf("expected empty response body, got %q", recorder.Body.String())
	}

	if recorder.Header().Get("Content-Type") != "" {
		t.Fatal("expected no response headers for canceled request")
	}
}
func TestWriteStorageErrorMapsDeadlineExceededToGatewayTimeout(t *testing.T) {
	recorder := httptest.NewRecorder()
	server := newTestServer(t)
	server.writeStorageError(recorder, context.DeadlineExceeded)

	if recorder.Code != http.StatusGatewayTimeout {
		t.Fatalf(
			"expected status %d, got %d",
			http.StatusGatewayTimeout,
			recorder.Code,
		)
	}

	if recorder.Header().Get("Content-Type") != "application/json" {
		t.Fatalf(
			"expected application/json content type, got %q",
			recorder.Header().Get("Content-Type"),
		)
	}

	if !strings.Contains(recorder.Body.String(), "request deadline exceeded") {
		t.Fatalf("unexpected response body: %s", recorder.Body.String())
	}
}
func TestConditionalDeleteWithMatchingUploadID(t *testing.T) {
	server := newTestServer(t)
	key := "conditional-delete.txt"
	uploadID := "owner-123"

	_, err := server.engine.Put(
		context.Background(),
		key,
		storage.ObjectMetadata{UploadID: uploadID},
		strings.NewReader("test content"),
	)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(
		http.MethodDelete,
		"/objects/"+key,
		nil,
	)
	req.Header.Set("X-Upload-ID", uploadID)

	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("expected %d, got %d: %s",
			http.StatusNoContent, rec.Code, rec.Body.String())
	}

	getReq := httptest.NewRequest(http.MethodGet, "/objects/"+key, nil)
	getRec := httptest.NewRecorder()
	server.ServeHTTP(getRec, getReq)

	if getRec.Code != http.StatusNotFound {
		t.Fatalf("expected %d after delete, got %d",
			http.StatusNotFound, getRec.Code)
	}
}
func TestConditionalDeleteRejectsDifferentUploadID(t *testing.T) {
	server := newTestServer(t)
	key := "protected-object.txt"

	_, err := server.engine.Put(
		context.Background(),
		key,
		storage.ObjectMetadata{UploadID: "original-owner"},
		strings.NewReader("must remain"),
	)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(
		http.MethodDelete,
		"/objects/"+key,
		nil,
	)
	req.Header.Set("X-Upload-ID", "different-owner")

	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, req)

	if rec.Code != http.StatusConflict {
		t.Fatalf("expected %d, got %d: %s",
			http.StatusConflict, rec.Code, rec.Body.String())
	}

	getReq := httptest.NewRequest(http.MethodGet, "/objects/"+key, nil)
	getRec := httptest.NewRecorder()
	server.ServeHTTP(getRec, getReq)

	if getRec.Code != http.StatusOK {
		t.Fatalf("object should remain; expected %d, got %d",
			http.StatusOK, getRec.Code)
	}

	if getRec.Body.String() != "must remain" {
		t.Fatalf("unexpected object content: %q", getRec.Body.String())
	}
}
func TestConditionalDeleteRejectsEmptyUploadID(t *testing.T) {
	server := newTestServer(t)
	key := "empty-upload-id.txt"

	_, err := server.engine.Put(
		context.Background(),
		key,
		storage.ObjectMetadata{UploadID: "original-owner"},
		strings.NewReader("must remain"),
	)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(
		http.MethodDelete,
		"/objects/"+key,
		nil,
	)
	req.Header.Set("X-Upload-ID", "")

	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected %d, got %d: %s",
			http.StatusBadRequest, rec.Code, rec.Body.String())
	}

	getReq := httptest.NewRequest(http.MethodGet, "/objects/"+key, nil)
	getRec := httptest.NewRecorder()
	server.ServeHTTP(getRec, getReq)

	if getRec.Code != http.StatusOK {
		t.Fatalf("object should remain; expected %d, got %d",
			http.StatusOK, getRec.Code)
	}
}
