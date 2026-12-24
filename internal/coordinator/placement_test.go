package coordinator

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestSelectNodes(t *testing.T) {
	server := New()

	now := time.Now().UTC()

	server.nodes["node-1"] = Node{
		ID:            "node-1",
		Address:       "http://localhost:19001",
		FreeBytes:     1000,
		Status:        "online",
		LastHeartbeat: now,
	}

	server.nodes["node-2"] = Node{
		ID:            "node-2",
		Address:       "http://localhost:9002",
		FreeBytes:     2000,
		Status:        "online",
		LastHeartbeat: now,
	}

	server.nodes["node-3"] = Node{
		ID:            "node-3",
		Address:       "http://localhost:9003",
		FreeBytes:     5000,
		Status:        "offline",
		LastHeartbeat: now,
	}

	selected, err := server.SelectNodes("documents/report.pdf", 500, 2)
	if err != nil {
		t.Fatalf("SelectNodes failed: %v", err)
	}

	if len(selected) != 2 {
		t.Fatalf("expected 2 nodes, got %d", len(selected))
	}

	for _, node := range selected {
		if node.Status != "online" {
			t.Fatalf("selected offline node: %s", node.ID)
		}

		if node.FreeBytes < 500 {
			t.Fatalf("selected node without enough space: %s", node.ID)
		}
	}
}

func TestSelectNodesInsufficientNodes(t *testing.T) {
	server := New()

	server.nodes["node-1"] = Node{
		ID:        "node-1",
		FreeBytes: 1000,
		Status:    "online",
	}

	_, err := server.SelectNodes("file.txt", 100, 3)

	if !errors.Is(err, ErrInsufficientNodes) {
		t.Fatalf("expected ErrInsufficientNodes, got %v", err)
	}
}

func TestSelectNodesDeterministic(t *testing.T) {
	server := New()

	now := time.Now().UTC()

	for _, id := range []string{"node-1", "node-2", "node-3", "node-4"} {
		server.nodes[id] = Node{
			ID:            id,
			FreeBytes:     1000,
			Status:        "online",
			LastHeartbeat: now,
		}
	}

	first, err := server.SelectNodes("images/photo.jpg", 100, 2)
	if err != nil {
		t.Fatal(err)
	}

	second, err := server.SelectNodes("images/photo.jpg", 100, 2)
	if err != nil {
		t.Fatal(err)
	}

	for i := range first {
		if first[i].ID != second[i].ID {
			t.Fatalf(
				"selection is not deterministic: %s != %s",
				first[i].ID,
				second[i].ID,
			)
		}
	}
}

func TestSelectNodesInvalidRequest(t *testing.T) {
	server := New()

	_, err := server.SelectNodes("", 100, 1)
	if !errors.Is(err, ErrInvalidPlacementRequest) {
		t.Fatalf("expected ErrInvalidPlacementRequest, got %v", err)
	}

	_, err = server.SelectNodes("file.txt", -1, 1)
	if !errors.Is(err, ErrInvalidPlacementRequest) {
		t.Fatalf("expected ErrInvalidPlacementRequest, got %v", err)
	}

	_, err = server.SelectNodes("file.txt", 100, 0)
	if !errors.Is(err, ErrInvalidPlacementRequest) {
		t.Fatalf("expected ErrInvalidPlacementRequest, got %v", err)
	}
}

func TestPlacementHTTP(t *testing.T) {
	server := New()

	now := time.Now().UTC()

	server.nodes["node-1"] = Node{
		ID:            "node-1",
		Address:       "http://localhost:19001",
		FreeBytes:     1000,
		Status:        "online",
		LastHeartbeat: now,
	}

	server.nodes["node-2"] = Node{
		ID:            "node-2",
		Address:       "http://localhost:9002",
		FreeBytes:     2000,
		Status:        "online",
		LastHeartbeat: now,
	}

	body := []byte(`{
		"object_key": "documents/report.pdf",
		"required_bytes": 500,
		"replicas": 2
	}`)

	req := httptest.NewRequest(
		http.MethodPost,
		"/placement",
		bytes.NewReader(body),
	)

	req.Header.Set("Content-Type", "application/json")

	recorder := httptest.NewRecorder()

	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf(
			"expected status %d, got %d: %s",
			http.StatusOK,
			recorder.Code,
			recorder.Body.String(),
		)
	}

	var result placementResponse

	if err := json.Unmarshal(recorder.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}

	if result.ObjectKey != "documents/report.pdf" {
		t.Fatalf("unexpected object key: %s", result.ObjectKey)
	}

	if result.Replicas != 2 || len(result.Nodes) != 2 {
		t.Fatalf("expected 2 replicas, got %d", result.Replicas)
	}
}

func TestPlacementHTTPInsufficientNodes(t *testing.T) {
	server := New()

	server.nodes["node-1"] = Node{
		ID:        "node-1",
		Address:   "http://localhost:19001",
		FreeBytes: 1000,
		Status:    "online",
	}

	body := []byte(`{
		"object_key": "file.txt",
		"required_bytes": 100,
		"replicas": 3
	}`)

	req := httptest.NewRequest(
		http.MethodPost,
		"/placement",
		bytes.NewReader(body),
	)

	recorder := httptest.NewRecorder()

	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf(
			"expected status %d, got %d",
			http.StatusServiceUnavailable,
			recorder.Code,
		)
	}
}

func TestPlacementHTTPInvalidRequest(t *testing.T) {
	server := New()

	body := []byte(`{
		"object_key": "",
		"required_bytes": 100,
		"replicas": 1
	}`)

	req := httptest.NewRequest(
		http.MethodPost,
		"/placement",
		bytes.NewReader(body),
	)

	recorder := httptest.NewRecorder()

	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf(
			"expected status %d, got %d",
			http.StatusBadRequest,
			recorder.Code,
		)
	}
}

func TestSelectNodesRejectsInvalidCapacityCounters(t *testing.T) {
	tests := []struct {
		name           string
		freeBytes      int64
		reservedBytes  int64
		committedBytes int64
	}{
		{
			name:           "negative reserved bytes",
			freeBytes:      1000,
			reservedBytes:  -1,
			committedBytes: 0,
		},
		{
			name:           "negative committed bytes",
			freeBytes:      1000,
			reservedBytes:  0,
			committedBytes: -1,
		},
		{
			name:           "accounted bytes exceed free bytes",
			freeBytes:      1000,
			reservedBytes:  700,
			committedBytes: 400,
		},
		{
			name:           "reserved bytes exceed free bytes",
			freeBytes:      1000,
			reservedBytes:  1001,
			committedBytes: 0,
		},
		{
			name:           "committed bytes exceed free bytes",
			freeBytes:      1000,
			reservedBytes:  0,
			committedBytes: 1001,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := New()

			server.nodes["node-1"] = Node{
				ID:             "node-1",
				FreeBytes:      tt.freeBytes,
				ReservedBytes:  tt.reservedBytes,
				CommittedBytes: tt.committedBytes,
				Status:         "online",
				LastHeartbeat:  time.Now().UTC(),
			}

			_, err := server.SelectNodes("file.txt", 100, 1)

			if !errors.Is(err, ErrInsufficientNodes) {
				t.Fatalf(
					"SelectNodes() error = %v, want ErrInsufficientNodes",
					err,
				)
			}
		})
	}
}
