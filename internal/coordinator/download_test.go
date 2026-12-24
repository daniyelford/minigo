package coordinator

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"minigo/pkg/storage"
)

func newDownloadTestServer(
	t *testing.T,
	responseStatus int,
	responseBody string,
	responseChecksum string,
) (*Server, string) {
	t.Helper()

	nodeServer := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet {
				t.Errorf("expected GET request, got %s", r.Method)
			}

			w.Header().Set("X-Checksum-Sha256", responseChecksum)
			w.WriteHeader(responseStatus)

			if responseStatus == http.StatusOK {
				_, _ = fmt.Fprint(w, responseBody)
			}
		},
	))

	t.Cleanup(nodeServer.Close)

	server := New()

	key := "folder/hello.txt"

	info := storage.ObjectInfo{
		Key:          key,
		Size:         int64(len(responseBody)),
		Checksum:     responseChecksum,
		LastModified: time.Now().UTC(),
	}

	server.mu.Lock()

	server.nodes["node-1"] = Node{
		ID:      "node-1",
		Address: nodeServer.URL,
		Status:  "online",
	}

	server.objects[key] = objectRecord{
		Info:   info,
		NodeID: "node-1",
	}

	server.mu.Unlock()

	return server, key
}

func TestDownloadObjectSuccess(t *testing.T) {
	content := "Hello from storage node!"
	checksum := strings.Repeat("a", 64)

	server, key := newDownloadTestServer(
		t,
		http.StatusOK,
		content,
		checksum,
	)

	req := httptest.NewRequest(
		http.MethodGet,
		"/objects/"+key,
		nil,
	)

	rec := httptest.NewRecorder()

	server.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d: %s",
			http.StatusOK, rec.Code, rec.Body.String())
	}

	if rec.Body.String() != content {
		t.Fatalf("unexpected response body: %q", rec.Body.String())
	}

	if got := rec.Header().Get("Content-Length"); got != fmt.Sprint(len(content)) {
		t.Fatalf("unexpected Content-Length: %q", got)
	}

	if got := rec.Header().Get("X-Checksum-Sha256"); got != checksum {
		t.Fatalf("unexpected checksum header: %q", got)
	}
}

func TestDownloadObjectNotFound(t *testing.T) {
	server := New()

	req := httptest.NewRequest(
		http.MethodGet,
		"/objects/missing.txt",
		nil,
	)

	rec := httptest.NewRecorder()

	server.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected status %d, got %d",
			http.StatusNotFound, rec.Code)
	}
}

func TestDownloadNodeOffline(t *testing.T) {
	server, key := newDownloadTestServer(
		t,
		http.StatusOK,
		"content",
		strings.Repeat("b", 64),
	)

	server.mu.Lock()

	node := server.nodes["node-1"]
	node.Status = "offline"
	server.nodes["node-1"] = node

	server.mu.Unlock()

	req := httptest.NewRequest(
		http.MethodGet,
		"/objects/"+key,
		nil,
	)

	rec := httptest.NewRecorder()

	server.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected status %d, got %d",
			http.StatusServiceUnavailable, rec.Code)
	}
}

func TestDownloadInvalidNodeChecksum(t *testing.T) {
	server, key := newDownloadTestServer(
		t,
		http.StatusOK,
		"content",
		strings.Repeat("c", 64),
	)

	server.mu.Lock()

	record := server.objects[key]
	record.Info.Checksum = strings.Repeat("d", 64)
	server.objects[key] = record

	server.mu.Unlock()

	req := httptest.NewRequest(
		http.MethodGet,
		"/objects/"+key,
		nil,
	)

	rec := httptest.NewRecorder()

	server.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("expected status %d, got %d",
			http.StatusBadGateway, rec.Code)
	}
}
func TestDownloadLogsIncompleteNodeTransfer(t *testing.T) {
	const (
		key          = "folder/incomplete.bin"
		expectedSize = int64(20)
		partialBody  = "short"
	)

	checksum := strings.Repeat("a", 64)

	nodeServer := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", fmt.Sprint(expectedSize))
			w.Header().Set("X-Checksum-Sha256", checksum)
			w.WriteHeader(http.StatusOK)

			_, _ = fmt.Fprint(w, partialBody)
		},
	))
	defer nodeServer.Close()

	server := New()

	server.mu.Lock()
	server.nodes["node-1"] = Node{
		ID:      "node-1",
		Address: nodeServer.URL,
		Status:  "online",
	}
	server.objects[key] = objectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     expectedSize,
			Checksum: checksum,
		},
		NodeID: "node-1",
	}
	server.mu.Unlock()

	var logOutput bytes.Buffer
	previousWriter := log.Writer()
	log.SetOutput(&logOutput)
	defer log.SetOutput(previousWriter)

	req := httptest.NewRequest(
		http.MethodGet,
		"/objects/"+key,
		nil,
	)

	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, rec.Code)
	}

	if rec.Body.String() != partialBody {
		t.Fatalf("unexpected partial body: %q", rec.Body.String())
	}

	if !strings.Contains(logOutput.String(), "incomplete") {
		t.Fatalf(
			"expected incomplete transfer to be logged, got: %q",
			logOutput.String(),
		)
	}
}
func newDownloadTestServerAtAddress(
	t *testing.T,
	address string,
) (*Server, string) {
	t.Helper()

	key := "folder/network-test.txt"
	checksum := strings.Repeat("a", 64)
	content := "download test"

	server := New()

	server.mu.Lock()
	server.nodes["node-1"] = Node{
		ID:      "node-1",
		Address: address,
		Status:  "online",
	}
	server.objects[key] = objectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     int64(len(content)),
			Checksum: checksum,
		},
		NodeID: "node-1",
	}
	server.mu.Unlock()

	return server, key
}

func TestDownloadNodeTimeoutReturns504(t *testing.T) {
	nodeServer := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		},
	))
	defer nodeServer.Close()

	server, key := newDownloadTestServerAtAddress(t, nodeServer.URL)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		200*time.Millisecond,
	)
	defer cancel()

	req := httptest.NewRequest(
		http.MethodGet,
		"/objects/"+key,
		nil,
	).WithContext(ctx)

	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, req)

	if rec.Code != http.StatusGatewayTimeout {
		t.Fatalf(
			"expected status %d, got %d: %s",
			http.StatusGatewayTimeout,
			rec.Code,
			rec.Body.String(),
		)
	}
}

func TestDownloadClientCancellationDoesNotWriteResponse(t *testing.T) {
	nodeServer := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		},
	))
	defer nodeServer.Close()

	server, key := newDownloadTestServerAtAddress(t, nodeServer.URL)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	req := httptest.NewRequest(
		http.MethodGet,
		"/objects/"+key,
		nil,
	).WithContext(ctx)

	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, req)

	if rec.Body.Len() != 0 {
		t.Fatalf(
			"expected no response body after cancellation, got %q",
			rec.Body.String(),
		)
	}
}

func TestDownloadNodeConnectionFailureReturns503(t *testing.T) {
	nodeServer := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {},
	))
	nodeAddress := nodeServer.URL
	nodeServer.Close()

	server, key := newDownloadTestServerAtAddress(t, nodeAddress)

	req := httptest.NewRequest(
		http.MethodGet,
		"/objects/"+key,
		nil,
	)

	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf(
			"expected status %d, got %d: %s",
			http.StatusServiceUnavailable,
			rec.Code,
			rec.Body.String(),
		)
	}
}
func TestDownloadResponseHeaderTimeoutReturns504(t *testing.T) {
	nodeServer := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(200 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprint(w, "download test")
		},
	))
	defer nodeServer.Close()

	server, key := newDownloadTestServerAtAddress(t, nodeServer.URL)

	server.nodeClient = &http.Client{
		Transport: &http.Transport{
			ResponseHeaderTimeout: 50 * time.Millisecond,
		},
	}

	req := httptest.NewRequest(
		http.MethodGet,
		"/objects/"+key,
		nil,
	)

	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, req)

	if rec.Code != http.StatusGatewayTimeout {
		t.Fatalf(
			"expected status %d, got %d: %s",
			http.StatusGatewayTimeout,
			rec.Code,
			rec.Body.String(),
		)
	}
}
