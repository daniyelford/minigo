package coordinator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"minigo/internal/disk"
	"minigo/internal/node"
	"minigo/pkg/storage"
)

func TestUploadObjectSuccess(t *testing.T) {
	payload := []byte("Hello from minigo")

	// Fake Storage Node: receives the upload and returns ObjectInfo.
	nodeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			t.Errorf("expected PUT, got %s", r.Method)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		if r.URL.EscapedPath() != "/objects/folder%2Fhello.txt" {
			t.Errorf("unexpected storage path: %s", r.URL.EscapedPath())
			http.Error(w, "unexpected path", http.StatusBadRequest)
			return
		}

		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read upload body: %v", err)
			http.Error(w, "cannot read body", http.StatusInternalServerError)
			return
		}

		if !bytes.Equal(body, payload) {
			t.Errorf("uploaded body mismatch: got %q, want %q", body, payload)
			http.Error(w, "body mismatch", http.StatusBadRequest)
			return
		}

		checksum := sha256.Sum256(payload)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)

		_ = json.NewEncoder(w).Encode(storage.ObjectInfo{
			Key:          "folder/hello.txt",
			Size:         int64(len(payload)),
			Checksum:     hex.EncodeToString(checksum[:]),
			LastModified: time.Now().UTC(),
		})
	}))
	defer nodeServer.Close()

	// Prepare Coordinator with one available Storage Node.
	server := New()

	server.mu.Lock()
	server.nodes["node-1"] = Node{
		ID:            "node-1",
		Address:       nodeServer.URL,
		DataDir:       "test-data",
		TotalBytes:    1024 * 1024,
		FreeBytes:     1024 * 1024,
		Status:        "online",
		LastHeartbeat: time.Now().UTC(),
	}
	server.mu.Unlock()

	// Send upload request to Coordinator.
	request := httptest.NewRequest(
		http.MethodPut,
		"/objects/folder%2Fhello.txt",
		bytes.NewReader(payload),
	)
	request.ContentLength = int64(len(payload))

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusCreated {
		t.Fatalf(
			"expected status %d, got %d: %s",
			http.StatusCreated,
			recorder.Code,
			recorder.Body.String(),
		)
	}

	var response uploadResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode upload response: %v", err)
	}

	if response.NodeID != "node-1" {
		t.Fatalf("expected node-1, got %q", response.NodeID)
	}

	if response.Object.Key != "folder/hello.txt" {
		t.Fatalf("unexpected object key: %q", response.Object.Key)
	}

	if response.Object.Size != int64(len(payload)) {
		t.Fatalf("unexpected object size: %d", response.Object.Size)
	}

	expectedChecksum := sha256.Sum256(payload)
	if response.Object.Checksum != hex.EncodeToString(expectedChecksum[:]) {
		t.Fatalf("unexpected checksum: %q", response.Object.Checksum)
	}

	// Verify capacity accounting after successful commit.
	server.mu.RLock()
	defer server.mu.RUnlock()

	node, ok := server.nodes["node-1"]
	if !ok {
		t.Fatal("storage node disappeared from coordinator registry")
	}

	if node.ReservedBytes != 0 {
		t.Errorf("expected reserved bytes 0, got %d", node.ReservedBytes)
	}

	if node.CommittedBytes != int64(len(payload)) {
		t.Errorf(
			"expected committed bytes %d, got %d",
			len(payload),
			node.CommittedBytes,
		)
	}

	if len(server.reservations) != 1 {
		t.Fatalf("expected 1 reservation, got %d", len(server.reservations))
	}

	for _, reservation := range server.reservations {
		if reservation.Status != ReservationCommitted {
			t.Errorf(
				"expected reservation status %q, got %q",
				ReservationCommitted,
				reservation.Status,
			)
		}
	}
}
func TestUploadFailureReleasesReservation(t *testing.T) {
	nodeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "simulated storage failure", http.StatusInternalServerError)
	}))
	defer nodeServer.Close()

	server := New()

	server.mu.Lock()
	server.nodes["node-1"] = Node{
		ID:            "node-1",
		Address:       nodeServer.URL,
		DataDir:       "test-data",
		TotalBytes:    1024 * 1024,
		FreeBytes:     1024 * 1024,
		Status:        "online",
		LastHeartbeat: time.Now().UTC(),
	}
	server.mu.Unlock()

	payload := []byte("this upload must fail")

	request := httptest.NewRequest(
		http.MethodPut,
		"/objects/failure.txt",
		bytes.NewReader(payload),
	)
	request.ContentLength = int64(len(payload))

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusBadGateway {
		t.Fatalf(
			"expected status %d, got %d: %s",
			http.StatusBadGateway,
			recorder.Code,
			recorder.Body.String(),
		)
	}

	server.mu.RLock()
	defer server.mu.RUnlock()

	node := server.nodes["node-1"]

	if node.ReservedBytes != 0 {
		t.Errorf("expected reserved bytes 0, got %d", node.ReservedBytes)
	}

	if node.CommittedBytes != 0 {
		t.Errorf("expected committed bytes 0, got %d", node.CommittedBytes)
	}

	if len(server.reservations) != 1 {
		t.Fatalf("expected 1 reservation, got %d", len(server.reservations))
	}

	for _, reservation := range server.reservations {
		if reservation.Status != ReservationCancelled {
			t.Errorf(
				"expected reservation status %q, got %q",
				ReservationCancelled,
				reservation.Status,
			)
		}
	}
}
func TestUploadInvalidChecksumCleansUpObject(t *testing.T) {
	var deleteCalled bool

	nodeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			_, _ = io.Copy(io.Discard, r.Body)

			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)

			_ = json.NewEncoder(w).Encode(storage.ObjectInfo{
				Key:      "invalid-checksum.txt",
				Size:     int64(len("test-data")),
				Checksum: "invalid-checksum",
			})

		case http.MethodDelete:
			deleteCalled = true
			w.WriteHeader(http.StatusNoContent)

		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	defer nodeServer.Close()

	server := New()

	server.mu.Lock()
	server.nodes["node-1"] = Node{
		ID:            "node-1",
		Address:       nodeServer.URL,
		DataDir:       "test-data",
		TotalBytes:    1024 * 1024,
		FreeBytes:     1024 * 1024,
		Status:        "online",
		LastHeartbeat: time.Now().UTC(),
	}
	server.mu.Unlock()

	payload := []byte("test-data")

	request := httptest.NewRequest(
		http.MethodPut,
		"/objects/invalid-checksum.txt",
		bytes.NewReader(payload),
	)
	request.ContentLength = int64(len(payload))

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusBadGateway {
		t.Fatalf("expected 502, got %d: %s", recorder.Code, recorder.Body.String())
	}

	if !deleteCalled {
		t.Error("expected Coordinator to delete invalid object from Storage Node")
	}

	server.mu.RLock()
	defer server.mu.RUnlock()

	node := server.nodes["node-1"]

	if node.ReservedBytes != 0 {
		t.Errorf("expected reserved bytes 0, got %d", node.ReservedBytes)
	}

	if node.CommittedBytes != 0 {
		t.Errorf("expected committed bytes 0, got %d", node.CommittedBytes)
	}
}
func TestUploadInvalidSizeCleansUpObject(t *testing.T) {
	var deleteCalled bool

	nodeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			_, _ = io.Copy(io.Discard, r.Body)

			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)

			_ = json.NewEncoder(w).Encode(storage.ObjectInfo{
				Key:      "invalid-size.txt",
				Size:     999, // عمداً اشتباه
				Checksum: "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
			})

		case http.MethodDelete:
			deleteCalled = true
			w.WriteHeader(http.StatusNoContent)

		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	defer nodeServer.Close()

	server := New()

	server.mu.Lock()
	server.nodes["node-1"] = Node{
		ID:            "node-1",
		Address:       nodeServer.URL,
		DataDir:       "test-data",
		TotalBytes:    1024 * 1024,
		FreeBytes:     1024 * 1024,
		Status:        "online",
		LastHeartbeat: time.Now().UTC(),
	}
	server.mu.Unlock()

	payload := []byte("test")

	request := httptest.NewRequest(
		http.MethodPut,
		"/objects/invalid-size.txt",
		bytes.NewReader(payload),
	)
	request.ContentLength = int64(len(payload))

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusBadGateway {
		t.Fatalf("expected 502, got %d: %s", recorder.Code, recorder.Body.String())
	}

	if !deleteCalled {
		t.Error("expected Coordinator to delete object with invalid size")
	}

	server.mu.RLock()
	defer server.mu.RUnlock()

	node := server.nodes["node-1"]

	if node.ReservedBytes != 0 {
		t.Errorf("expected reserved bytes 0, got %d", node.ReservedBytes)
	}

	if node.CommittedBytes != 0 {
		t.Errorf("expected committed bytes 0, got %d", node.CommittedBytes)
	}
}
func TestUploadInvalidKeyCleansUpObject(t *testing.T) {
	var deleteCalled bool

	nodeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			_, _ = io.Copy(io.Discard, r.Body)

			checksum := sha256.Sum256([]byte("test"))

			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)

			_ = json.NewEncoder(w).Encode(storage.ObjectInfo{
				Key:      "another-object.txt", // عمداً اشتباه
				Size:     4,
				Checksum: hex.EncodeToString(checksum[:]),
			})

		case http.MethodDelete:
			deleteCalled = true
			w.WriteHeader(http.StatusNoContent)

		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	defer nodeServer.Close()

	server := New()

	server.mu.Lock()
	server.nodes["node-1"] = Node{
		ID:            "node-1",
		Address:       nodeServer.URL,
		DataDir:       "test-data",
		TotalBytes:    1024 * 1024,
		FreeBytes:     1024 * 1024,
		Status:        "online",
		LastHeartbeat: time.Now().UTC(),
	}
	server.mu.Unlock()

	payload := []byte("test")

	request := httptest.NewRequest(
		http.MethodPut,
		"/objects/expected-object.txt",
		bytes.NewReader(payload),
	)
	request.ContentLength = int64(len(payload))

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusBadGateway {
		t.Fatalf("expected 502, got %d: %s", recorder.Code, recorder.Body.String())
	}

	if !deleteCalled {
		t.Error("expected Coordinator to delete object with invalid key")
	}

	server.mu.RLock()
	defer server.mu.RUnlock()

	node := server.nodes["node-1"]

	if node.ReservedBytes != 0 {
		t.Errorf("expected reserved bytes 0, got %d", node.ReservedBytes)
	}

	if node.CommittedBytes != 0 {
		t.Errorf("expected committed bytes 0, got %d", node.CommittedBytes)
	}
}
func newUploadTestCoordinator(nodeAddress string) *Server {
	server := New()

	server.mu.Lock()
	server.nodes["node-1"] = Node{
		ID:            "node-1",
		Address:       nodeAddress,
		DataDir:       "test-data",
		TotalBytes:    1024 * 1024,
		FreeBytes:     1024 * 1024,
		Status:        "online",
		LastHeartbeat: time.Now().UTC(),
	}
	server.mu.Unlock()

	return server
}

func assertUploadReservationCancelled(t *testing.T, server *Server) {
	t.Helper()

	server.mu.RLock()
	defer server.mu.RUnlock()

	node := server.nodes["node-1"]

	if node.ReservedBytes != 0 {
		t.Errorf("expected reserved bytes 0, got %d", node.ReservedBytes)
	}

	if node.CommittedBytes != 0 {
		t.Errorf("expected committed bytes 0, got %d", node.CommittedBytes)
	}

	if len(server.reservations) != 1 {
		t.Fatalf("expected 1 reservation, got %d", len(server.reservations))
	}

	for _, reservation := range server.reservations {
		if reservation.Status != ReservationCancelled {
			t.Errorf(
				"expected reservation status %q, got %q",
				ReservationCancelled,
				reservation.Status,
			)
		}
	}
}

func TestUploadNodeUnavailableReturns503(t *testing.T) {
	nodeServer := httptest.NewServer(http.HandlerFunc(func(
		w http.ResponseWriter,
		r *http.Request,
	) {
		w.WriteHeader(http.StatusCreated)
	}))
	nodeAddress := nodeServer.URL
	nodeServer.Close()

	server := newUploadTestCoordinator(nodeAddress)

	payload := []byte("unavailable node")
	request := httptest.NewRequest(
		http.MethodPut,
		"/objects/unavailable.txt",
		bytes.NewReader(payload),
	)
	request.ContentLength = int64(len(payload))

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf(
			"expected status %d, got %d: %s",
			http.StatusServiceUnavailable,
			recorder.Code,
			recorder.Body.String(),
		)
	}

	assertUploadReservationCancelled(t, server)
}

func TestUploadNodeTimeoutReturns504(t *testing.T) {
	releaseNode := make(chan struct{})

	nodeServer := httptest.NewServer(http.HandlerFunc(func(
		w http.ResponseWriter,
		r *http.Request,
	) {
		<-releaseNode
	}))
	defer func() {
		close(releaseNode)
		nodeServer.Close()
	}()

	server := newUploadTestCoordinator(nodeServer.URL)

	payload := []byte("timeout upload")

	ctx, cancel := context.WithTimeout(
		context.Background(),
		200*time.Millisecond,
	)
	defer cancel()

	request := httptest.NewRequest(
		http.MethodPut,
		"/objects/timeout.txt",
		bytes.NewReader(payload),
	).WithContext(ctx)
	request.ContentLength = int64(len(payload))

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusGatewayTimeout {
		t.Fatalf(
			"expected status %d, got %d: %s",
			http.StatusGatewayTimeout,
			recorder.Code,
			recorder.Body.String(),
		)
	}

	assertUploadReservationCancelled(t, server)
}

func TestUploadClientCancellationDoesNotWriteResponse(t *testing.T) {
	nodeServer := httptest.NewServer(http.HandlerFunc(func(
		w http.ResponseWriter,
		r *http.Request,
	) {
		<-r.Context().Done()
	}))
	defer nodeServer.Close()

	server := newUploadTestCoordinator(nodeServer.URL)

	payload := []byte("cancelled upload")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	request := httptest.NewRequest(
		http.MethodPut,
		"/objects/cancelled.txt",
		bytes.NewReader(payload),
	).WithContext(ctx)
	request.ContentLength = int64(len(payload))

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)

	if recorder.Body.Len() != 0 {
		t.Fatalf(
			"expected no response body, got %q",
			recorder.Body.String(),
		)
	}

	if recorder.Header().Get("Content-Type") != "" {
		t.Errorf(
			"expected no response headers, got %v",
			recorder.Header(),
		)
	}

	assertUploadReservationCancelled(t, server)
}
func TestUploadCatalogPersistenceFailureReleasesReservation(t *testing.T) {
	var deleteCalled bool

	nodeServer := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodPut:
				payload, err := io.ReadAll(r.Body)
				if err != nil {
					t.Errorf("read upload body: %v", err)
					http.Error(w, "read failed", http.StatusInternalServerError)
					return
				}

				checksum := sha256.Sum256(payload)

				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)

				_ = json.NewEncoder(w).Encode(storage.ObjectInfo{
					Key:          "catalog-failure.txt",
					Size:         int64(len(payload)),
					Checksum:     hex.EncodeToString(checksum[:]),
					LastModified: time.Now().UTC(),
				})

			case http.MethodDelete:
				deleteCalled = true
				w.WriteHeader(http.StatusNoContent)

			default:
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			}
		},
	))
	defer nodeServer.Close()

	server := newUploadTestCoordinator(nodeServer.URL)

	// Using an existing directory as the index file path forces
	// saveObjectIndex to fail when it tries to replace the index.
	server.objectIndexPath = t.TempDir()

	payload := []byte("catalog persistence failure")

	request := httptest.NewRequest(
		http.MethodPut,
		"/objects/catalog-failure.txt",
		bytes.NewReader(payload),
	)
	request.ContentLength = int64(len(payload))

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf(
			"expected status %d, got %d: %s",
			http.StatusInternalServerError,
			recorder.Code,
			recorder.Body.String(),
		)
	}

	if !deleteCalled {
		t.Fatal("expected Storage Node cleanup")
	}

	assertUploadReservationCancelled(t, server)

	if _, err := server.Get("catalog-failure.txt"); err == nil {
		t.Fatal("catalog record must not exist after persistence failure")
	}
}
func TestConcurrentUploadsSameKey(t *testing.T) {
	const (
		objectKey = "concurrent/same-key.txt"
		nodeID    = "node-1"
	)

	payload := []byte("concurrent upload payload")

	// Create a real Disk Engine.
	engine, err := disk.New(t.TempDir())
	if err != nil {
		t.Fatalf("create disk engine: %v", err)
	}
	t.Cleanup(func() {
		if err := engine.Close(); err != nil {
			t.Errorf("close storage engine: %v", err)
		}
	})
	// Create a real Storage Node HTTP server.
	storageNode, err := node.New(engine)
	if err != nil {
		t.Fatalf("create storage node: %v", err)
	}

	nodeHTTP := httptest.NewServer(storageNode)
	defer nodeHTTP.Close()

	// Create Coordinator and register the real Storage Node.
	server := New()

	server.mu.Lock()
	server.nodes[nodeID] = Node{
		ID:            nodeID,
		Address:       nodeHTTP.URL,
		DataDir:       t.TempDir(),
		TotalBytes:    1024 * 1024,
		FreeBytes:     1024 * 1024,
		Status:        "online",
		LastHeartbeat: time.Now().UTC(),
	}
	server.mu.Unlock()

	type uploadResult struct {
		status int
		body   string
	}

	results := make(chan uploadResult, 2)
	start := make(chan struct{})

	// Start two uploads at approximately the same time.
	for i := 0; i < 2; i++ {
		go func() {
			<-start

			request := httptest.NewRequest(
				http.MethodPut,
				"/objects/"+objectKey,
				bytes.NewReader(payload),
			)
			request.ContentLength = int64(len(payload))

			recorder := httptest.NewRecorder()
			server.ServeHTTP(recorder, request)

			results <- uploadResult{
				status: recorder.Code,
				body:   recorder.Body.String(),
			}
		}()
	}

	close(start)

	first := <-results
	second := <-results

	statuses := []int{first.status, second.status}

	successCount := 0
	conflictCount := 0

	for _, status := range statuses {
		switch status {
		case http.StatusCreated:
			successCount++
		case http.StatusConflict:
			conflictCount++
		default:
			t.Fatalf(
				"unexpected upload status %d; responses: %q, %q",
				status,
				first.body,
				second.body,
			)
		}
	}

	if successCount != 1 {
		t.Fatalf("expected exactly one successful upload, got %d", successCount)
	}

	if conflictCount != 1 {
		t.Fatalf("expected exactly one conflict, got %d", conflictCount)
	}

	// Verify that exactly one catalog record exists.
	record, err := server.Get(objectKey)
	if err != nil {
		t.Fatalf("get catalog record: %v", err)
	}

	if record.Info.Size != int64(len(payload)) {
		t.Fatalf(
			"unexpected catalog size: got %d, want %d",
			record.Info.Size,
			len(payload),
		)
	}

	if record.NodeID != nodeID {
		t.Fatalf("unexpected catalog node ID: %s", record.NodeID)
	}

	// Verify the actual stored object.
	reader, info, err := engine.Get(context.Background(), objectKey)
	if err != nil {
		t.Fatalf("get stored object: %v", err)
	}
	defer reader.Close()

	storedPayload, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read stored object: %v", err)
	}

	if !bytes.Equal(storedPayload, payload) {
		t.Fatalf("stored payload does not match uploaded payload")
	}

	if info.Size != int64(len(payload)) {
		t.Fatalf("unexpected stored object size: %d", info.Size)
	}

	// Verify capacity accounting.
	server.mu.RLock()
	registeredNode := server.nodes[nodeID]
	server.mu.RUnlock()

	if registeredNode.ReservedBytes != 0 {
		t.Fatalf(
			"expected zero reserved bytes, got %d",
			registeredNode.ReservedBytes,
		)
	}

	if registeredNode.CommittedBytes != int64(len(payload)) {
		t.Fatalf(
			"expected committed bytes %d, got %d",
			len(payload),
			registeredNode.CommittedBytes,
		)
	}
}

func TestCleanupStoredObject(t *testing.T) {
	tests := []struct {
		name       string
		statusCode int
		wantError  bool
	}{
		{
			name:       "success",
			statusCode: http.StatusNoContent,
		},
		{
			name:       "already missing",
			statusCode: http.StatusNotFound,
		},
		{
			name:       "server error",
			statusCode: http.StatusInternalServerError,
			wantError:  true,
		},
		{
			name:       "forbidden",
			statusCode: http.StatusForbidden,
			wantError:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := httptest.NewServer(http.HandlerFunc(
				func(w http.ResponseWriter, r *http.Request) {
					if r.Method != http.MethodDelete {
						t.Errorf("method = %s, want DELETE", r.Method)
					}

					w.WriteHeader(tt.statusCode)
				},
			))
			defer node.Close()

			err := cleanupStoredObject(node.URL, "folder/test.txt")

			if (err != nil) != tt.wantError {
				t.Fatalf("error = %v, wantError = %v", err, tt.wantError)
			}
		})
	}
}

func TestCleanupStoredObjectNetworkFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {},
	))

	address := server.URL
	server.Close()

	err := cleanupStoredObject(address, "test.txt")
	if err == nil {
		t.Fatal("expected network error")
	}
}

func TestCleanupStoredObjectInvalidAddress(t *testing.T) {
	err := cleanupStoredObject("://invalid-address", "test.txt")
	if err == nil {
		t.Fatal("expected request creation error")
	}

	if !containsErrorText(err, "create cleanup request") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func containsErrorText(err error, text string) bool {
	return err != nil && fmt.Sprint(err) != "" &&
		len(fmt.Sprint(err)) >= len(text) &&
		fmt.Sprint(err)[:len(text)] == text
}
func TestUploadResponseHeaderTimeoutReturns504(t *testing.T) {
	nodeServer := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(200 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprint(w, `{"key":"timeout.txt"}`)
		},
	))
	defer nodeServer.Close()

	server := newUploadTestCoordinator(nodeServer.URL)

	server.nodeClient = &http.Client{
		Transport: &http.Transport{
			ResponseHeaderTimeout: 50 * time.Millisecond,
		},
	}

	payload := []byte("timeout upload")

	request := httptest.NewRequest(
		http.MethodPut,
		"/objects/timeout.txt",
		bytes.NewReader(payload),
	)
	request.ContentLength = int64(len(payload))

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusGatewayTimeout {
		t.Fatalf(
			"expected status %d, got %d: %s",
			http.StatusGatewayTimeout,
			recorder.Code,
			recorder.Body.String(),
		)
	}

	assertUploadReservationCancelled(t, server)
}
