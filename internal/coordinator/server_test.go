package coordinator

import (
	"bytes"
	"context"
	"encoding/json"
	"minigo/pkg/storage"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestNodeMarkedOffline(t *testing.T) {
	server := New()

	now := time.Now().UTC()

	server.nodes["node-1"] = Node{
		ID:            "node-1",
		Address:       "http://localhost:19001",
		Status:        "online",
		LastHeartbeat: now.Add(-40 * time.Second),
	}

	server.nodes["node-2"] = Node{
		ID:            "node-2",
		Address:       "http://localhost:9002",
		Status:        "online",
		LastHeartbeat: now.Add(-10 * time.Second),
	}

	server.updateNodeStatuses(now)

	server.mu.RLock()
	defer server.mu.RUnlock()

	if server.nodes["node-1"].Status != "offline" {
		t.Fatal("node-1 should be offline")
	}

	if server.nodes["node-2"].Status != "online" {
		t.Fatal("node-2 should remain online")
	}
}

func TestNodeHeartbeatRestoresOnlineStatus(t *testing.T) {
	server := New()

	now := time.Now().UTC()

	server.nodes["node-1"] = Node{
		ID:            "node-1",
		Status:        "offline",
		LastHeartbeat: now.Add(-time.Minute),
	}

	server.mu.Lock()

	node := server.nodes["node-1"]
	node.Status = "online"
	node.LastHeartbeat = now
	server.nodes["node-1"] = node

	server.mu.Unlock()

	server.mu.RLock()
	defer server.mu.RUnlock()

	if server.nodes["node-1"].Status != "online" {
		t.Fatal("node should return online after heartbeat")
	}
}

func sendTestHeartbeat(
	t *testing.T,
	server *Server,
	nodeID string,
	freeBytes int64,
	observedAt time.Time,
) *httptest.ResponseRecorder {
	t.Helper()

	payload := heartbeatRequest{
		FreeBytes:  freeBytes,
		ObservedAt: observedAt,
	}

	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}

	req := httptest.NewRequest(
		http.MethodPut,
		"/nodes/"+nodeID+"/heartbeat",
		bytes.NewReader(body),
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	return recorder
}

func TestHeartbeatDoesNotReconcileCommitFromOldSnapshot(t *testing.T) {
	s := newReservationTestServer(1000)

	reservation, _, err := s.Reserve("file-a.txt", 600, 1)
	if err != nil {
		t.Fatalf("Reserve() error = %v", err)
	}

	committed, err := s.CommitReservation(reservation.ID)
	if err != nil {
		t.Fatalf("CommitReservation() error = %v", err)
	}

	oldSnapshot := committed.CommittedAt.Add(-time.Second)

	recorder := sendTestHeartbeat(
		t,
		s,
		"node-1",
		1000,
		oldSnapshot,
	)

	if recorder.Code != http.StatusOK {
		t.Fatalf("Heartbeat status = %d, want %d: %s",
			recorder.Code,
			http.StatusOK,
			recorder.Body.String(),
		)
	}

	node := s.nodes["node-1"]

	if node.CommittedBytes != 600 {
		t.Fatalf(
			"CommittedBytes = %d, want 600",
			node.CommittedBytes,
		)
	}

	if len(s.reservations[reservation.ID].ReconciledNodeIDs) != 0 {
		t.Fatal("old snapshot must not reconcile committed reservation")
	}
}

func TestHeartbeatReconcilesCommittedReservation(t *testing.T) {
	s := newReservationTestServer(1000)

	reservation, _, err := s.Reserve("file-a.txt", 600, 1)
	if err != nil {
		t.Fatalf("Reserve() error = %v", err)
	}

	_, err = s.CommitReservation(reservation.ID)
	if err != nil {
		t.Fatalf("CommitReservation() error = %v", err)
	}

	observedAt := time.Now().UTC()

	recorder := sendTestHeartbeat(
		t,
		s,
		"node-1",
		400,
		observedAt,
	)

	if recorder.Code != http.StatusOK {
		t.Fatalf("Heartbeat status = %d, want %d: %s",
			recorder.Code,
			http.StatusOK,
			recorder.Body.String(),
		)
	}

	node := s.nodes["node-1"]

	if node.FreeBytes != 400 {
		t.Fatalf("FreeBytes = %d, want 400", node.FreeBytes)
	}

	if node.CommittedBytes != 0 {
		t.Fatalf("CommittedBytes = %d, want 0", node.CommittedBytes)
	}

	current := s.reservations[reservation.ID]

	if !containsNodeID(current.ReconciledNodeIDs, "node-1") {
		t.Fatal("node-1 was not marked as reconciled")
	}
}

func TestHeartbeatDoesNotReconcileSameCommitTwice(t *testing.T) {
	s := newReservationTestServer(1000)

	reservation, _, err := s.Reserve("file-a.txt", 600, 1)
	if err != nil {
		t.Fatalf("Reserve() error = %v", err)
	}

	_, err = s.CommitReservation(reservation.ID)
	if err != nil {
		t.Fatalf("CommitReservation() error = %v", err)
	}

	observedAt := time.Now().UTC()

	first := sendTestHeartbeat(
		t,
		s,
		"node-1",
		400,
		observedAt,
	)

	if first.Code != http.StatusOK {
		t.Fatalf("first Heartbeat status = %d, want %d",
			first.Code,
			http.StatusOK,
		)
	}

	second := sendTestHeartbeat(
		t,
		s,
		"node-1",
		400,
		observedAt,
	)

	if second.Code != http.StatusOK {
		t.Fatalf("second Heartbeat status = %d, want %d",
			second.Code,
			http.StatusOK,
		)
	}

	node := s.nodes["node-1"]

	if node.CommittedBytes != 0 {
		t.Fatalf(
			"CommittedBytes = %d after repeated heartbeat, want 0",
			node.CommittedBytes,
		)
	}

	reconciled := s.reservations[reservation.ID].ReconciledNodeIDs

	if len(reconciled) != 1 {
		t.Fatalf(
			"ReconciledNodeIDs count = %d, want 1",
			len(reconciled),
		)
	}
}
func TestHeartbeatRejectsOlderCapacityObservation(t *testing.T) {
	s := newReservationTestServer(1000)

	newerSnapshot := time.Now().UTC()

	s.nodes["node-1"] = Node{
		ID:                 "node-1",
		Address:            "http://localhost:19001",
		TotalBytes:         1000,
		FreeBytes:          400,
		CommittedBytes:     200,
		CapacityObservedAt: newerSnapshot,
		Status:             "online",
		LastHeartbeat:      newerSnapshot,
	}

	recorder := sendTestHeartbeat(
		t,
		s,
		"node-1",
		900,
		newerSnapshot.Add(-time.Second),
	)

	if recorder.Code != http.StatusConflict {
		t.Fatalf(
			"Heartbeat status = %d, want %d",
			recorder.Code,
			http.StatusConflict,
		)
	}

	node := s.nodes["node-1"]

	if node.FreeBytes != 400 {
		t.Fatalf("FreeBytes = %d, want 400", node.FreeBytes)
	}

	if node.CommittedBytes != 200 {
		t.Fatalf("CommittedBytes = %d, want 200", node.CommittedBytes)
	}
}
func TestRegisterNodePreservesCapacityAccounting(t *testing.T) {
	s := newReservationTestServer(1000)

	observedAt := time.Now().UTC().Add(-time.Minute)

	s.nodes["node-1"] = Node{
		ID:                 "node-1",
		Address:            "http://localhost:19001",
		DataDir:            "./data-node-1",
		TotalBytes:         1000,
		FreeBytes:          400,
		ReservedBytes:      100,
		CommittedBytes:     200,
		CapacityObservedAt: observedAt,
		Status:             "offline",
		LastHeartbeat:      observedAt,
	}

	payload := registerRequest{
		ID:         "node-1",
		Address:    "http://localhost:19001",
		DataDir:    "./data-node-1",
		TotalBytes: 1000,
		FreeBytes:  900,
		ObservedAt: time.Now().UTC(),
	}

	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}

	req := httptest.NewRequest(
		http.MethodPost,
		"/nodes/register",
		bytes.NewReader(body),
	)

	recorder := httptest.NewRecorder()
	s.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusCreated {
		t.Fatalf(
			"Register status = %d, want %d: %s",
			recorder.Code,
			http.StatusCreated,
			recorder.Body.String(),
		)
	}

	node := s.nodes["node-1"]

	if node.ReservedBytes != 100 {
		t.Fatalf("ReservedBytes = %d, want 100", node.ReservedBytes)
	}

	if node.CommittedBytes != 200 {
		t.Fatalf("CommittedBytes = %d, want 200", node.CommittedBytes)
	}

	if !node.CapacityObservedAt.Equal(observedAt) {
		t.Fatal("CapacityObservedAt was not preserved")
	}

	if node.Status != "online" {
		t.Fatalf("Status = %q, want online", node.Status)
	}
}
func TestGetNodeEndpoint(t *testing.T) {
	server := New()

	server.nodes["node-1"] = Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	req := httptest.NewRequest(
		http.MethodGet,
		"/nodes/node-1",
		nil,
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf(
			"status = %d, want %d: %s",
			recorder.Code,
			http.StatusOK,
			recorder.Body.String(),
		)
	}

	var node Node
	if err := json.NewDecoder(recorder.Body).Decode(&node); err != nil {
		t.Fatalf("decode response: %v", err)
	}

	if node.ID != "node-1" {
		t.Fatalf("node ID = %q, want node-1", node.ID)
	}
}
func TestGetObjectRecordEndpoint(t *testing.T) {
	server := New()

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      "documents/report.pdf",
			Checksum: strings.Repeat("0", 64),
			Size:     1024,
		},
		NodeID: "node-1",
	}

	if err := server.Store(record.Info.Key, record); err != nil {
		t.Fatalf("Store() error = %v", err)
	}

	req := httptest.NewRequest(
		http.MethodGet,
		"/internal/objects/documents/report.pdf",
		nil,
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf(
			"status = %d, want %d: %s",
			recorder.Code,
			http.StatusOK,
			recorder.Body.String(),
		)
	}

	var got ObjectRecord
	if err := json.NewDecoder(recorder.Body).Decode(&got); err != nil {
		t.Fatalf("decode response: %v", err)
	}

	if got.Info.Key != record.Info.Key {
		t.Fatalf("key = %q, want %q", got.Info.Key, record.Info.Key)
	}

	if got.NodeID != record.NodeID {
		t.Fatalf("node ID = %q, want %q", got.NodeID, record.NodeID)
	}
}
func TestGetObjectRecordNotFound(t *testing.T) {
	server := New()

	req := httptest.NewRequest(
		http.MethodGet,
		"/internal/objects/missing.txt",
		nil,
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusNotFound {
		t.Fatalf(
			"status = %d, want %d: %s",
			recorder.Code,
			http.StatusNotFound,
			recorder.Body.String(),
		)
	}
}
func TestPutObjectRecordEndpoint(t *testing.T) {
	server := New()

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      "documents/report.pdf",
			Size:     1024,
			Checksum: strings.Repeat("0", 64),
		},
		NodeID: "node-1",
	}

	body, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}

	req := httptest.NewRequest(
		http.MethodPut,
		"/internal/objects/documents/report.pdf",
		bytes.NewReader(body),
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusNoContent {
		t.Fatalf(
			"status = %d, want %d: %s",
			recorder.Code,
			http.StatusNoContent,
			recorder.Body.String(),
		)
	}

	got, err := server.Get(record.Info.Key)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}

	if got.NodeID != record.NodeID {
		t.Fatalf("NodeID = %q, want %q", got.NodeID, record.NodeID)
	}
}
func TestPutObjectRecordIfNoneMatchRejectsDuplicate(t *testing.T) {
	server := New()

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      "documents/report.pdf",
			Size:     1024,
			Checksum: strings.Repeat("0", 64),
		},
		NodeID: "node-1",
	}

	body, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}

	send := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(
			http.MethodPut,
			"/internal/objects/documents/report.pdf",
			bytes.NewReader(body),
		)
		req.Header.Set("If-None-Match", "*")

		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, req)
		return recorder
	}

	first := send()
	if first.Code != http.StatusCreated {
		t.Fatalf("first status = %d, want %d", first.Code, http.StatusCreated)
	}

	second := send()
	if second.Code != http.StatusConflict {
		t.Fatalf(
			"second status = %d, want %d: %s",
			second.Code,
			http.StatusConflict,
			second.Body.String(),
		)
	}
}
func TestDeleteObjectRecordEndpoint(t *testing.T) {
	server := New()

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      "documents/report.pdf",
			Size:     1024,
			Checksum: strings.Repeat("0", 64),
		},
		NodeID: "node-1",
	}

	if err := server.Store(record.Info.Key, record); err != nil {
		t.Fatalf("Store() error = %v", err)
	}

	req := httptest.NewRequest(
		http.MethodDelete,
		"/internal/objects/documents/report.pdf",
		nil,
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusNoContent {
		t.Fatalf(
			"status = %d, want %d: %s",
			recorder.Code,
			http.StatusNoContent,
			recorder.Body.String(),
		)
	}

	_, err := server.Get(record.Info.Key)
	if err == nil {
		t.Fatal("Get() expected error after deletion")
	}
}
func TestDeleteObjectRecordNotFound(t *testing.T) {
	server := New()

	req := httptest.NewRequest(
		http.MethodDelete,
		"/internal/objects/missing.txt",
		nil,
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusNotFound {
		t.Fatalf(
			"status = %d, want %d: %s",
			recorder.Code,
			http.StatusNotFound,
			recorder.Body.String(),
		)
	}
}
func TestGetObjectRecordEndpointWithEncodedKey(t *testing.T) {
	server := New()

	key := "documents/my report.pdf"

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: strings.Repeat("0", 64),
		},
		NodeID: "node-1",
	}

	if err := server.Store(key, record); err != nil {
		t.Fatalf("Store() error = %v", err)
	}

	req := httptest.NewRequest(
		http.MethodGet,
		"/internal/objects/documents/my%20report.pdf",
		nil,
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf(
			"status = %d, want %d: %s",
			recorder.Code,
			http.StatusOK,
			recorder.Body.String(),
		)
	}

	var got ObjectRecord
	if err := json.NewDecoder(recorder.Body).Decode(&got); err != nil {
		t.Fatalf("decode response: %v", err)
	}

	if got.Info.Key != key {
		t.Fatalf("key = %q, want %q", got.Info.Key, key)
	}
}
func TestPutObjectRecordRejectsInvalidIfNoneMatch(t *testing.T) {
	server := New()

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      "documents/report.pdf",
			Size:     1024,
			Checksum: strings.Repeat("0", 64),
		},
		NodeID: "node-1",
	}

	body, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}

	req := httptest.NewRequest(
		http.MethodPut,
		"/internal/objects/documents/report.pdf",
		bytes.NewReader(body),
	)
	req.Header.Set("If-None-Match", "invalid-value")

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf(
			"status = %d, want %d: %s",
			recorder.Code,
			http.StatusBadRequest,
			recorder.Body.String(),
		)
	}
	if _, err := server.Get(record.Info.Key); err == nil {
		t.Fatal("object record must not be stored when If-None-Match is invalid")
	}
}
func TestPutObjectRecordRejectsUnknownJSONField(t *testing.T) {
	server := New()

	body := []byte(`{
		"object": {
			"key": "documents/report.pdf",
			"size": 1024,
			"checksum": "` + strings.Repeat("0", 64) + `"
		},
		"node_id": "node-1",
		"unexpected": true
	}`)

	req := httptest.NewRequest(
		http.MethodPut,
		"/internal/objects/documents/report.pdf",
		bytes.NewReader(body),
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf(
			"status = %d, want %d: %s",
			recorder.Code,
			http.StatusBadRequest,
			recorder.Body.String(),
		)
	}
}
func TestPutObjectRecordRejectsInvalidJSON(t *testing.T) {
	server := New()

	req := httptest.NewRequest(
		http.MethodPut,
		"/internal/objects/documents/report.pdf",
		bytes.NewReader([]byte(`{"object":`)),
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf(
			"status = %d, want %d: %s",
			recorder.Code,
			http.StatusBadRequest,
			recorder.Body.String(),
		)
	}
}
func TestPutObjectRecordRejectsMultipleJSONValues(t *testing.T) {
	server := New()

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      "documents/report.pdf",
			Size:     1024,
			Checksum: strings.Repeat("0", 64),
		},
		NodeID: "node-1",
	}

	body, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}

	body = append(body, []byte(` {"extra": true}`)...)

	req := httptest.NewRequest(
		http.MethodPut,
		"/internal/objects/documents/report.pdf",
		bytes.NewReader(body),
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf(
			"status = %d, want %d: %s",
			recorder.Code,
			http.StatusBadRequest,
			recorder.Body.String(),
		)
	}

	if _, err := server.Get(record.Info.Key); err == nil {
		t.Fatal("record must not be stored when multiple JSON values are sent")
	}
}
func TestPutObjectRecordRejectsOversizedBody(t *testing.T) {
	server := New()

	body := bytes.NewReader(
		append(
			[]byte(`{"object":`),
			bytes.Repeat([]byte("a"), 1<<20)...,
		),
	)

	req := httptest.NewRequest(
		http.MethodPut,
		"/internal/objects/documents/report.pdf",
		body,
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf(
			"status = %d, want %d: %s",
			recorder.Code,
			http.StatusBadRequest,
			recorder.Body.String(),
		)
	}
}
func TestPutObjectRecordRejectsMismatchedObjectKey(t *testing.T) {
	server := New()

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      "documents/another.pdf",
			Size:     1024,
			Checksum: strings.Repeat("0", 64),
		},
		NodeID: "node-1",
	}

	body, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}

	req := httptest.NewRequest(
		http.MethodPut,
		"/internal/objects/documents/report.pdf",
		bytes.NewReader(body),
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf(
			"status = %d, want %d: %s",
			recorder.Code,
			http.StatusBadRequest,
			recorder.Body.String(),
		)
	}

	if _, err := server.Get(record.Info.Key); err == nil {
		t.Fatal("mismatched object record must not be stored")
	}
}
func TestCoordinatorMethodNotAllowed(t *testing.T) {
	server := New()

	tests := []struct {
		name       string
		method     string
		path       string
		wantAllow  string
		wantStatus int
	}{
		{
			name:       "health",
			method:     http.MethodPost,
			path:       "/health",
			wantAllow:  http.MethodGet,
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:       "register node",
			method:     http.MethodGet,
			path:       "/nodes/register",
			wantAllow:  http.MethodPost,
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:       "heartbeat",
			method:     http.MethodGet,
			path:       "/nodes/node-1/heartbeat",
			wantAllow:  http.MethodPut,
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:       "list nodes",
			method:     http.MethodPost,
			path:       "/nodes",
			wantAllow:  http.MethodGet,
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:       "get node",
			method:     http.MethodDelete,
			path:       "/nodes/node-1",
			wantAllow:  http.MethodGet,
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:       "placement",
			method:     http.MethodGet,
			path:       "/placement",
			wantAllow:  http.MethodPost,
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:       "reservation",
			method:     http.MethodGet,
			path:       "/reservations",
			wantAllow:  http.MethodPost,
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:       "cancel reservation",
			method:     http.MethodGet,
			path:       "/reservations/res-1",
			wantAllow:  http.MethodDelete,
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:       "commit reservation",
			method:     http.MethodDelete,
			path:       "/reservations/res-1/commit",
			wantAllow:  http.MethodPost,
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:       "internal object",
			method:     http.MethodPost,
			path:       "/internal/objects/file.txt",
			wantAllow:  "GET, PUT, DELETE",
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:       "list deleting objects",
			method:     http.MethodPost,
			path:       "/internal/object-deletions",
			wantAllow:  http.MethodGet,
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:       "mark object deleting",
			method:     http.MethodGet,
			path:       "/internal/object-deletions/documents/report.pdf/mark",
			wantAllow:  http.MethodPost,
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:       "commit object deletion",
			method:     http.MethodGet,
			path:       "/internal/object-deletions/documents/report.pdf/commit",
			wantAllow:  http.MethodPost,
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:       "public object",
			method:     http.MethodDelete,
			path:       "/objects/file.txt",
			wantAllow:  "GET, PUT",
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:       "unknown path",
			method:     http.MethodPost,
			path:       "/unknown",
			wantStatus: http.StatusNotFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, tt.path, nil)
			recorder := httptest.NewRecorder()

			server.ServeHTTP(recorder, req)

			if recorder.Code != tt.wantStatus {
				t.Fatalf(
					"status = %d, want %d; body = %s",
					recorder.Code,
					tt.wantStatus,
					recorder.Body.String(),
				)
			}

			if got := recorder.Header().Get("Allow"); got != tt.wantAllow {
				t.Fatalf("Allow = %q, want %q", got, tt.wantAllow)
			}
		})
	}
}
func TestPutObjectRecordRejectsDeletingRecord(t *testing.T) {
	server := New()

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      "documents/report.pdf",
			Size:     1024,
			Checksum: strings.Repeat("0", 64),
		},
		NodeID: "node-1",
		Status: ObjectStatusDeleting,
	}

	if err := server.Store(record.Info.Key, record); err != nil {
		t.Fatalf("Store() error = %v", err)
	}

	replacement := record
	replacement.NodeID = "node-2"
	body, err := json.Marshal(replacement)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	req := httptest.NewRequest(
		http.MethodPut,
		"/internal/objects/documents/report.pdf",
		bytes.NewReader(body),
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusConflict {
		t.Fatalf(
			"status = %d, want %d: %s",
			recorder.Code,
			http.StatusConflict,
			recorder.Body.String(),
		)
	}

	got, err := server.Get(record.Info.Key)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}

	if got.NodeID != "node-1" {
		t.Fatalf("NodeID = %q, want node-1", got.NodeID)
	}

	if got.Status != ObjectStatusDeleting {
		t.Fatalf(
			"Status = %q, want %q",
			got.Status,
			ObjectStatusDeleting,
		)
	}
}
func TestMarkObjectDeletingEndpoint(t *testing.T) {
	server := New()

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      "documents/report.pdf",
			Size:     1024,
			Checksum: strings.Repeat("0", 64),
		},
		NodeID: "node-1",
	}

	if err := server.Store(record.Info.Key, record); err != nil {
		t.Fatalf("Store() error = %v", err)
	}

	body, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	req := httptest.NewRequest(
		http.MethodPost,
		"/internal/object-deletions/documents/report.pdf/mark",
		bytes.NewReader(body),
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusNoContent {
		t.Fatalf(
			"status = %d, want %d: %s",
			recorder.Code,
			http.StatusNoContent,
			recorder.Body.String(),
		)
	}

	got, err := server.Get(record.Info.Key)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}

	if got.Status != ObjectStatusDeleting {
		t.Fatalf(
			"Status = %q, want %q",
			got.Status,
			ObjectStatusDeleting,
		)
	}
}
func TestCommitObjectDeletionEndpoint(t *testing.T) {
	server := New()

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      "documents/report.pdf",
			Size:     1024,
			Checksum: strings.Repeat("0", 64),
		},
		NodeID: "node-1",
		Status: ObjectStatusDeleting,
	}

	if err := server.Store(record.Info.Key, record); err != nil {
		t.Fatalf("Store() error = %v", err)
	}

	body, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	req := httptest.NewRequest(
		http.MethodPost,
		"/internal/object-deletions/documents/report.pdf/commit",
		bytes.NewReader(body),
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusNoContent {
		t.Fatalf(
			"status = %d, want %d: %s",
			recorder.Code,
			http.StatusNoContent,
			recorder.Body.String(),
		)
	}

	if _, err := server.Get(record.Info.Key); err == nil {
		t.Fatal("Get() expected error after commit")
	}
}
func TestListDeletingObjectsEndpoint(t *testing.T) {
	server := New()

	records := []ObjectRecord{
		{
			Info: storage.ObjectInfo{
				Key:      "documents/report.pdf",
				Size:     1024,
				Checksum: strings.Repeat("0", 64),
			},
			NodeID: "node-1",
			Status: ObjectStatusDeleting,
		},
		{
			Info: storage.ObjectInfo{
				Key:      "images/photo.jpg",
				Size:     2048,
				Checksum: strings.Repeat("1", 64),
			},
			NodeID: "node-2",
			Status: ObjectStatusActive,
		},
		{
			Info: storage.ObjectInfo{
				Key:      "documents/archive.pdf",
				Size:     4096,
				Checksum: strings.Repeat("2", 64),
			},
			NodeID: "node-1",
			Status: ObjectStatusDeleting,
		},
	}

	for _, record := range records {
		if err := server.Store(record.Info.Key, record); err != nil {
			t.Fatalf("Store(%q) error = %v", record.Info.Key, err)
		}
	}

	req := httptest.NewRequest(
		http.MethodGet,
		"/internal/object-deletions",
		nil,
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf(
			"status = %d, want %d: %s",
			recorder.Code,
			http.StatusOK,
			recorder.Body.String(),
		)
	}

	var got []ObjectRecord
	if err := json.NewDecoder(recorder.Body).Decode(&got); err != nil {
		t.Fatalf("Decode() error = %v", err)
	}

	if len(got) != 2 {
		t.Fatalf("record count = %d, want 2", len(got))
	}

	for _, record := range got {
		if record.Status != ObjectStatusDeleting {
			t.Errorf(
				"record %q has status %q, want deleting",
				record.Info.Key,
				record.Status,
			)
		}
	}
}

func TestMarkObjectDeletingRejectsInvalidJSON(t *testing.T) {
	server := New()

	req := httptest.NewRequest(
		http.MethodPost,
		"/internal/object-deletions/documents/report.pdf/mark",
		strings.NewReader("{invalid"),
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}
}

func TestMarkObjectDeletingRejectsMismatchedObjectKey(t *testing.T) {
	server := New()

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      "documents/other.pdf",
			Size:     1024,
			Checksum: strings.Repeat("0", 64),
		},
		NodeID: "node-1",
	}

	body, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	req := httptest.NewRequest(
		http.MethodPost,
		"/internal/object-deletions/documents/report.pdf/mark",
		bytes.NewReader(body),
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}

	if _, err := server.Get(record.Info.Key); err == nil {
		t.Fatal("mismatched request unexpectedly changed catalog")
	}
}

func TestMarkObjectDeletingRejectsMultipleJSONValues(t *testing.T) {
	server := New()

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      "documents/report.pdf",
			Size:     1024,
			Checksum: strings.Repeat("0", 64),
		},
		NodeID: "node-1",
	}

	body, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	body = append(body, []byte(` {}`)...)

	req := httptest.NewRequest(
		http.MethodPost,
		"/internal/object-deletions/documents/report.pdf/mark",
		bytes.NewReader(body),
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}

	if _, err := server.Get(record.Info.Key); err == nil {
		t.Fatal("invalid request unexpectedly created a catalog record")
	}
}

func TestCommitObjectDeletionRejectsActiveRecord(t *testing.T) {
	server := New()

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      "documents/report.pdf",
			Size:     1024,
			Checksum: strings.Repeat("0", 64),
		},
		NodeID: "node-1",
		Status: ObjectStatusActive,
	}

	if err := server.Store(record.Info.Key, record); err != nil {
		t.Fatalf("Store() error = %v", err)
	}

	body, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	req := httptest.NewRequest(
		http.MethodPost,
		"/internal/object-deletions/documents/report.pdf/commit",
		bytes.NewReader(body),
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusConflict {
		t.Fatalf(
			"status = %d, want %d: %s",
			recorder.Code,
			http.StatusConflict,
			recorder.Body.String(),
		)
	}

	got, err := server.Get(record.Info.Key)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}

	if got.Status != ObjectStatusActive {
		t.Fatalf("Status = %q, want %q", got.Status, ObjectStatusActive)
	}
}

func TestMarkObjectDeletingRejectsOversizedBody(t *testing.T) {
	server := New()

	body := strings.Repeat(" ", (1<<20)+1)

	req := httptest.NewRequest(
		http.MethodPost,
		"/internal/object-deletions/documents/report.pdf/mark",
		strings.NewReader(body),
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf(
			"status = %d, want %d",
			recorder.Code,
			http.StatusBadRequest,
		)
	}
}

func TestCommitObjectDeletionRejectsInvalidJSON(t *testing.T) {
	server := New()

	req := httptest.NewRequest(
		http.MethodPost,
		"/internal/object-deletions/documents/report.pdf/commit",
		strings.NewReader("{invalid"),
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}
}

func TestCommitObjectDeletionRejectsMismatchedObjectKey(t *testing.T) {
	server := New()

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      "documents/other.pdf",
			Size:     1024,
			Checksum: strings.Repeat("0", 64),
		},
		NodeID: "node-1",
		Status: ObjectStatusDeleting,
	}

	body, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	req := httptest.NewRequest(
		http.MethodPost,
		"/internal/object-deletions/documents/report.pdf/commit",
		bytes.NewReader(body),
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}
}

func TestCommitObjectDeletionRejectsMultipleJSONValues(t *testing.T) {
	server := New()

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      "documents/report.pdf",
			Size:     1024,
			Checksum: strings.Repeat("0", 64),
		},
		NodeID: "node-1",
		Status: ObjectStatusDeleting,
	}

	body, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	body = append(body, []byte(` {}`)...)

	req := httptest.NewRequest(
		http.MethodPost,
		"/internal/object-deletions/documents/report.pdf/commit",
		bytes.NewReader(body),
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}

	if _, err := server.Get(record.Info.Key); err == nil {
		t.Fatal("invalid request unexpectedly deleted a catalog record")
	}
}

func TestCommitObjectDeletionRejectsOversizedBody(t *testing.T) {
	server := New()

	body := strings.Repeat(" ", (1<<20)+1)

	req := httptest.NewRequest(
		http.MethodPost,
		"/internal/object-deletions/documents/report.pdf/commit",
		strings.NewReader(body),
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf(
			"status = %d, want %d",
			recorder.Code,
			http.StatusBadRequest,
		)
	}
}

func TestMarkObjectDeletingEndpointWithEncodedKey(t *testing.T) {
	server := New()

	key := "documents/my report.pdf"

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: strings.Repeat("0", 64),
		},
		NodeID: "node-1",
	}

	if err := server.Store(key, record); err != nil {
		t.Fatalf("Store() error = %v", err)
	}

	body, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	req := httptest.NewRequest(
		http.MethodPost,
		"/internal/object-deletions/documents/my%20report.pdf/mark",
		bytes.NewReader(body),
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusNoContent {
		t.Fatalf(
			"status = %d, want %d: %s",
			recorder.Code,
			http.StatusNoContent,
			recorder.Body.String(),
		)
	}

	got, err := server.Get(key)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}

	if got.Status != ObjectStatusDeleting {
		t.Fatalf(
			"Status = %q, want %q",
			got.Status,
			ObjectStatusDeleting,
		)
	}
}

func TestCommitObjectDeletionEndpointWithEncodedKey(t *testing.T) {
	server := New()

	key := "documents/my report.pdf"

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: strings.Repeat("0", 64),
		},
		NodeID: "node-1",
		Status: ObjectStatusDeleting,
	}

	if err := server.Store(key, record); err != nil {
		t.Fatalf("Store() error = %v", err)
	}

	body, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	req := httptest.NewRequest(
		http.MethodPost,
		"/internal/object-deletions/documents/my%20report.pdf/commit",
		bytes.NewReader(body),
	)

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusNoContent {
		t.Fatalf(
			"status = %d, want %d: %s",
			recorder.Code,
			http.StatusNoContent,
			recorder.Body.String(),
		)
	}

	if _, err := server.Get(key); err == nil {
		t.Fatal("Get() expected error after commit")
	}
}
func TestHeartbeatPersistenceFailureDoesNotReconcileCommit(t *testing.T) {
	server := newReservationTestServer(1000)

	reservation, _, err := server.Reserve("object-1", 600, 1)
	if err != nil {
		t.Fatalf("Reserve() error = %v", err)
	}

	if _, err := server.CommitReservation(reservation.ID); err != nil {
		t.Fatalf("CommitReservation() error = %v", err)
	}

	committedAt := *server.reservations[reservation.ID].CommittedAt

	server.reservationIndexPath = t.TempDir()

	observedAt := committedAt.Add(time.Second)
	beforeNode := server.nodes["node-1"]

	recorder := sendTestHeartbeat(
		t,
		server,
		"node-1",
		400,
		observedAt,
	)

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf(
			"heartbeat status = %d, want %d; body = %s",
			recorder.Code,
			http.StatusInternalServerError,
			recorder.Body.String(),
		)
	}

	node := server.nodes["node-1"]

	if node.CommittedBytes != 600 {
		t.Errorf("CommittedBytes = %d, want 600", node.CommittedBytes)
	}

	if node.FreeBytes != beforeNode.FreeBytes {
		t.Errorf(
			"FreeBytes = %d, want %d",
			node.FreeBytes,
			beforeNode.FreeBytes,
		)
	}

	if !node.CapacityObservedAt.Equal(beforeNode.CapacityObservedAt) {
		t.Errorf(
			"CapacityObservedAt = %v, want %v",
			node.CapacityObservedAt,
			beforeNode.CapacityObservedAt,
		)
	}

	if !node.LastHeartbeat.Equal(beforeNode.LastHeartbeat) {
		t.Errorf(
			"LastHeartbeat = %v, want %v",
			node.LastHeartbeat,
			beforeNode.LastHeartbeat,
		)
	}

	if node.Status != beforeNode.Status {
		t.Errorf("Status = %q, want %q", node.Status, beforeNode.Status)
	}

	storedReservation, exists := server.reservations[reservation.ID]
	if !exists {
		t.Fatal("reservation disappeared after failed heartbeat")
	}

	if len(storedReservation.ReconciledNodeIDs) != 0 {
		t.Errorf(
			"ReconciledNodeIDs = %v, want empty",
			storedReservation.ReconciledNodeIDs,
		)
	}
}

func TestRegisterNodeRebuildsCapacityAfterRestart(t *testing.T) {
	server := New()

	now := time.Now().UTC().Truncate(time.Second)
	observedAt := now.Add(-30 * time.Second)

	createdAt := now.Add(-2 * time.Minute)
	pendingExpiresAt := now.Add(time.Minute)
	expiredAt := now.Add(-time.Second)

	committedBeforeSnapshot := now.Add(-time.Minute)
	committedAfterSnapshot := now.Add(-10 * time.Second)

	server.reservationIndexPath = t.TempDir() + "/reservations.json"

	server.reservations = map[string]Reservation{
		"pending-valid": {
			ID:            "pending-valid",
			ObjectKey:     "object-pending",
			RequiredBytes: 100,
			Replicas:      1,
			NodeIDs:       []string{"node-1"},
			Status:        ReservationPending,
			CreatedAt:     createdAt,
			ExpiresAt:     pendingExpiresAt,
		},
		"pending-expired": {
			ID:            "pending-expired",
			ObjectKey:     "object-expired",
			RequiredBytes: 200,
			Replicas:      1,
			NodeIDs:       []string{"node-1"},
			Status:        ReservationPending,
			CreatedAt:     createdAt,
			ExpiresAt:     expiredAt,
		},
		"committed-before": {
			ID:            "committed-before",
			ObjectKey:     "object-before",
			RequiredBytes: 300,
			Replicas:      1,
			NodeIDs:       []string{"node-1"},
			Status:        ReservationCommitted,
			CreatedAt:     createdAt,
			ExpiresAt:     pendingExpiresAt,
			CommittedAt:   &committedBeforeSnapshot,
		},
		"committed-after": {
			ID:            "committed-after",
			ObjectKey:     "object-after",
			RequiredBytes: 400,
			Replicas:      1,
			NodeIDs:       []string{"node-1"},
			Status:        ReservationCommitted,
			CreatedAt:     createdAt,
			ExpiresAt:     pendingExpiresAt,
			CommittedAt:   &committedAfterSnapshot,
		},
	}

	body, err := json.Marshal(registerRequest{
		ID:         "node-1",
		Address:    "http://localhost:19001",
		DataDir:    "./data-node-1",
		TotalBytes: 10000,
		FreeBytes:  19000,
		ObservedAt: observedAt,
	})
	if err != nil {
		t.Fatalf("Marshal register request: %v", err)
	}

	req := httptest.NewRequest(
		http.MethodPost,
		"/nodes/register",
		bytes.NewReader(body),
	)
	recorder := httptest.NewRecorder()

	server.registerNode(recorder, req)

	if recorder.Code != http.StatusCreated {
		t.Fatalf(
			"register status = %d, want %d; body = %s",
			recorder.Code,
			http.StatusCreated,
			recorder.Body.String(),
		)
	}

	node, exists := server.nodes["node-1"]
	if !exists {
		t.Fatal("registered node was not stored")
	}

	if node.ReservedBytes != 100 {
		t.Errorf("ReservedBytes = %d, want 100", node.ReservedBytes)
	}

	if node.CommittedBytes != 400 {
		t.Errorf("CommittedBytes = %d, want 400", node.CommittedBytes)
	}

	if !node.CapacityObservedAt.Equal(observedAt) {
		t.Errorf(
			"CapacityObservedAt = %v, want %v",
			node.CapacityObservedAt,
			observedAt,
		)
	}

	if got := server.reservations["pending-expired"].Status; got != ReservationExpired {
		t.Errorf("expired reservation status = %q, want %q", got, ReservationExpired)
	}

	before := server.reservations["committed-before"]
	if !containsNodeID(before.ReconciledNodeIDs, "node-1") {
		t.Error("committed-before reservation was not reconciled")
	}

	after := server.reservations["committed-after"]
	if containsNodeID(after.ReconciledNodeIDs, "node-1") {
		t.Error("committed-after reservation was incorrectly reconciled")
	}

	persisted, err := loadReservationIndex(server.reservationIndexPath)
	if err != nil {
		t.Fatalf("load persisted reservations: %v", err)
	}

	if persisted["pending-expired"].Status != ReservationExpired {
		t.Error("expired reservation status was not persisted")
	}

	if !containsNodeID(
		persisted["committed-before"].ReconciledNodeIDs,
		"node-1",
	) {
		t.Error("committed-before reconciliation was not persisted")
	}
}
func TestRegisterNodePersistenceFailureDoesNotRegisterNode(t *testing.T) {
	server := New()

	now := time.Now().UTC().Truncate(time.Second)

	createdAt := now.Add(-2 * time.Minute)
	expiredAt := now.Add(-time.Second)
	committedAt := now.Add(-time.Minute)
	observedAt := now.Add(-30 * time.Second)

	server.reservations = map[string]Reservation{
		"pending-expired": {
			ID:            "pending-expired",
			ObjectKey:     "object-expired",
			RequiredBytes: 200,
			Replicas:      1,
			NodeIDs:       []string{"node-1"},
			Status:        ReservationPending,
			CreatedAt:     createdAt,
			ExpiresAt:     expiredAt,
		},
		"committed-before": {
			ID:            "committed-before",
			ObjectKey:     "object-before",
			RequiredBytes: 300,
			Replicas:      1,
			NodeIDs:       []string{"node-1"},
			Status:        ReservationCommitted,
			CreatedAt:     createdAt,
			ExpiresAt:     now.Add(time.Minute),
			CommittedAt:   &committedAt,
		},
	}

	server.reservationIndexPath = t.TempDir()

	beforeReservations := cloneReservations(server.reservations)

	body, err := json.Marshal(registerRequest{
		ID:         "node-1",
		Address:    "http://localhost:19001",
		DataDir:    "./data-node-1",
		TotalBytes: 10000,
		FreeBytes:  19000,
		ObservedAt: observedAt,
	})
	if err != nil {
		t.Fatalf("Marshal register request: %v", err)
	}

	req := httptest.NewRequest(
		http.MethodPost,
		"/nodes/register",
		bytes.NewReader(body),
	)

	recorder := httptest.NewRecorder()

	server.registerNode(recorder, req)

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf(
			"register status = %d, want %d; body = %s",
			recorder.Code,
			http.StatusInternalServerError,
			recorder.Body.String(),
		)
	}

	if _, exists := server.nodes["node-1"]; exists {
		t.Error("node was registered despite persistence failure")
	}

	if !reflect.DeepEqual(server.reservations, beforeReservations) {
		t.Error("reservations changed despite persistence failure")
	}
}

func TestRegisterNodeRejectsOlderCapacityObservation(t *testing.T) {
	s := newReservationTestServer(1000)

	now := time.Now().UTC()
	newerSnapshot := now.Add(-time.Minute)
	olderSnapshot := now.Add(-2 * time.Minute)

	s.nodes["node-1"] = Node{
		ID:                 "node-1",
		Address:            "http://localhost:19001",
		DataDir:            "./data-node-1",
		TotalBytes:         1000,
		FreeBytes:          400,
		ReservedBytes:      100,
		CommittedBytes:     200,
		CapacityObservedAt: newerSnapshot,
		Status:             "offline",
		LastHeartbeat:      newerSnapshot,
	}

	payload := registerRequest{
		ID:         "node-1",
		Address:    "http://localhost:19001",
		DataDir:    "./data-node-1",
		TotalBytes: 1000,
		FreeBytes:  900,
		ObservedAt: olderSnapshot,
	}

	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}

	req := httptest.NewRequest(
		http.MethodPost,
		"/nodes/register",
		bytes.NewReader(body),
	)

	recorder := httptest.NewRecorder()
	s.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusConflict {
		t.Fatalf(
			"Register status = %d, want %d: %s",
			recorder.Code,
			http.StatusConflict,
			recorder.Body.String(),
		)
	}

	node := s.nodes["node-1"]

	if node.FreeBytes != 400 {
		t.Errorf("FreeBytes = %d, want 400", node.FreeBytes)
	}

	if node.ReservedBytes != 100 {
		t.Errorf("ReservedBytes = %d, want 100", node.ReservedBytes)
	}

	if node.CommittedBytes != 200 {
		t.Errorf("CommittedBytes = %d, want 200", node.CommittedBytes)
	}

	if !node.CapacityObservedAt.Equal(newerSnapshot) {
		t.Error("CapacityObservedAt changed after stale registration")
	}

	if node.Status != "offline" {
		t.Errorf("Status = %q, want offline", node.Status)
	}

	if !node.LastHeartbeat.Equal(newerSnapshot) {
		t.Error("LastHeartbeat changed after stale registration")
	}
}
func TestRegisterNodeRejectsReservedCapacityOverflow(t *testing.T) {
	server := New()

	now := time.Now().UTC().Truncate(time.Second)
	maxInt64 := int64(^uint64(0) >> 1)

	server.reservations = map[string]Reservation{
		"pending-large": {
			ID:            "pending-large",
			ObjectKey:     "object-large",
			RequiredBytes: maxInt64,
			Replicas:      1,
			NodeIDs:       []string{"node-1"},
			Status:        ReservationPending,
			CreatedAt:     now,
			ExpiresAt:     now.Add(time.Hour),
		},
		"pending-small": {
			ID:            "pending-small",
			ObjectKey:     "object-small",
			RequiredBytes: 1,
			Replicas:      1,
			NodeIDs:       []string{"node-1"},
			Status:        ReservationPending,
			CreatedAt:     now,
			ExpiresAt:     now.Add(time.Hour),
		},
	}

	body, err := json.Marshal(registerRequest{
		ID:         "node-1",
		Address:    "http://localhost:19001",
		DataDir:    "./data-node-1",
		TotalBytes: maxInt64,
		FreeBytes:  maxInt64,
		ObservedAt: now,
	})
	if err != nil {
		t.Fatalf("Marshal register request: %v", err)
	}

	req := httptest.NewRequest(
		http.MethodPost,
		"/nodes/register",
		bytes.NewReader(body),
	)
	recorder := httptest.NewRecorder()

	server.registerNode(recorder, req)

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf(
			"register status = %d, want %d; body = %s",
			recorder.Code,
			http.StatusInternalServerError,
			recorder.Body.String(),
		)
	}

	if _, exists := server.nodes["node-1"]; exists {
		t.Fatal("node was registered despite capacity overflow")
	}

	for _, id := range []string{"pending-large", "pending-small"} {
		if got := server.reservations[id].Status; got != ReservationPending {
			t.Errorf("reservation %q status = %q, want %q", id, got, ReservationPending)
		}
	}
}

func TestRegisterNodeRejectsCommittedCapacityOverflow(t *testing.T) {
	server := New()

	now := time.Now().UTC().Truncate(time.Second)
	committedAt := now.Add(time.Minute)
	maxInt64 := int64(^uint64(0) >> 1)

	server.reservations = map[string]Reservation{
		"committed-large": {
			ID:            "committed-large",
			ObjectKey:     "object-large",
			RequiredBytes: maxInt64,
			Replicas:      1,
			NodeIDs:       []string{"node-1"},
			Status:        ReservationCommitted,
			CreatedAt:     now,
			ExpiresAt:     now.Add(time.Hour),
			CommittedAt:   &committedAt,
		},
		"committed-small": {
			ID:            "committed-small",
			ObjectKey:     "object-small",
			RequiredBytes: 1,
			Replicas:      1,
			NodeIDs:       []string{"node-1"},
			Status:        ReservationCommitted,
			CreatedAt:     now,
			ExpiresAt:     now.Add(time.Hour),
			CommittedAt:   &committedAt,
		},
	}

	body, err := json.Marshal(registerRequest{
		ID:         "node-1",
		Address:    "http://localhost:19001",
		DataDir:    "./data-node-1",
		TotalBytes: maxInt64,
		FreeBytes:  maxInt64,
		ObservedAt: now,
	})
	if err != nil {
		t.Fatalf("Marshal register request: %v", err)
	}

	req := httptest.NewRequest(
		http.MethodPost,
		"/nodes/register",
		bytes.NewReader(body),
	)
	recorder := httptest.NewRecorder()

	server.registerNode(recorder, req)

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf(
			"register status = %d, want %d; body = %s",
			recorder.Code,
			http.StatusInternalServerError,
			recorder.Body.String(),
		)
	}

	if _, exists := server.nodes["node-1"]; exists {
		t.Fatal("node was registered despite committed capacity overflow")
	}

	for _, id := range []string{"committed-large", "committed-small"} {
		if got := server.reservations[id].Status; got != ReservationCommitted {
			t.Errorf(
				"reservation %q status = %q, want %q",
				id,
				got,
				ReservationCommitted,
			)
		}

		if len(server.reservations[id].ReconciledNodeIDs) != 0 {
			t.Errorf(
				"reservation %q was reconciled despite registration failure",
				id,
			)
		}
	}
}

func TestHeartbeatRejectsReconciledBytesOverflow(t *testing.T) {
	s := newReservationTestServer(int64(^uint64(0) >> 1))

	now := time.Now().UTC()
	maxInt64 := int64(^uint64(0) >> 1)
	committedAt := now.Add(-time.Minute)

	s.nodes["node-1"] = Node{
		ID:                 "node-1",
		Address:            "http://localhost:19001",
		DataDir:            "./data-node-1",
		TotalBytes:         maxInt64,
		FreeBytes:          maxInt64,
		CommittedBytes:     maxInt64,
		CapacityObservedAt: now.Add(-2 * time.Minute),
		Status:             "online",
		LastHeartbeat:      now.Add(-2 * time.Minute),
	}

	s.reservations = map[string]Reservation{
		"committed-large": {
			ID:            "committed-large",
			ObjectKey:     "object-large",
			RequiredBytes: maxInt64,
			Replicas:      1,
			NodeIDs:       []string{"node-1"},
			Status:        ReservationCommitted,
			CreatedAt:     committedAt,
			ExpiresAt:     now.Add(time.Hour),
			CommittedAt:   &committedAt,
		},
		"committed-small": {
			ID:            "committed-small",
			ObjectKey:     "object-small",
			RequiredBytes: 1,
			Replicas:      1,
			NodeIDs:       []string{"node-1"},
			Status:        ReservationCommitted,
			CreatedAt:     committedAt,
			ExpiresAt:     now.Add(time.Hour),
			CommittedAt:   &committedAt,
		},
	}

	recorder := sendTestHeartbeat(t, s, "node-1", maxInt64, now)

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf(
			"Heartbeat status = %d, want %d; body = %s",
			recorder.Code,
			http.StatusInternalServerError,
			recorder.Body.String(),
		)
	}

	node := s.nodes["node-1"]
	if node.CommittedBytes != maxInt64 {
		t.Errorf(
			"CommittedBytes = %d, want %d",
			node.CommittedBytes,
			maxInt64,
		)
	}

	for _, id := range []string{"committed-large", "committed-small"} {
		if containsNodeID(s.reservations[id].ReconciledNodeIDs, "node-1") {
			t.Errorf("reservation %q was reconciled despite overflow", id)
		}
	}
}

func TestHeartbeatRejectsCommittedCapacityUnderflow(t *testing.T) {
	s := newReservationTestServer(1000)

	now := time.Now().UTC()
	committedAt := now.Add(-time.Minute)

	s.nodes["node-1"] = Node{
		ID:                 "node-1",
		Address:            "http://localhost:19001",
		DataDir:            "./data-node-1",
		TotalBytes:         1000,
		FreeBytes:          1000,
		CommittedBytes:     100,
		CapacityObservedAt: now.Add(-2 * time.Minute),
		Status:             "online",
		LastHeartbeat:      now.Add(-2 * time.Minute),
	}

	s.reservations = map[string]Reservation{
		"committed-large": {
			ID:            "committed-large",
			ObjectKey:     "object-large",
			RequiredBytes: 200,
			Replicas:      1,
			NodeIDs:       []string{"node-1"},
			Status:        ReservationCommitted,
			CreatedAt:     committedAt,
			ExpiresAt:     now.Add(time.Hour),
			CommittedAt:   &committedAt,
		},
	}

	recorder := sendTestHeartbeat(t, s, "node-1", 800, now)

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf(
			"Heartbeat status = %d, want %d; body = %s",
			recorder.Code,
			http.StatusInternalServerError,
			recorder.Body.String(),
		)
	}

	node := s.nodes["node-1"]
	if node.CommittedBytes != 100 {
		t.Errorf("CommittedBytes = %d, want 100", node.CommittedBytes)
	}

	if containsNodeID(
		s.reservations["committed-large"].ReconciledNodeIDs,
		"node-1",
	) {
		t.Error("reservation was reconciled despite committed capacity underflow")
	}
}
func TestServerRunStopsAfterContextCancellation(t *testing.T) {
	server := New()

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})

	go func() {
		defer close(done)
		server.Run(ctx, time.Hour)
	}()

	cancel()

	select {
	case <-done:
		// Run stopped successfully.
	case <-time.After(time.Second):
		t.Fatal("Server.Run did not stop after context cancellation")
	}
}
