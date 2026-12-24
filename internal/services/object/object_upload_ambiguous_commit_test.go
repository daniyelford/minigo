package object

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	coordinatorclient "minigo/internal/clients/coordinator"
	"minigo/internal/coordinator"
	"minigo/internal/disk"
	internalErrors "minigo/internal/internalErrors"
	nodeServer "minigo/internal/node"
	"minigo/pkg/storage"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type dropFirstCommitResponseTransport struct {
	base http.RoundTripper

	mu            sync.Mutex
	commitCalls   int
	dropResponses int
}

func (t *dropFirstCommitResponseTransport) RoundTrip(
	req *http.Request,
) (*http.Response, error) {
	isCommit := req.Method == http.MethodPost &&
		strings.HasSuffix(req.URL.Path, "/commit")

	if !isCommit {
		return t.base.RoundTrip(req)
	}

	t.mu.Lock()
	t.commitCalls++
	call := t.commitCalls
	t.mu.Unlock()

	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}

	if call <= t.dropResponses {
		_ = resp.Body.Close()
		return nil, errors.New("simulated lost commit response")
	}

	return resp, nil
}

func (t *dropFirstCommitResponseTransport) Calls() int {
	t.mu.Lock()
	defer t.mu.Unlock()

	return t.commitCalls
}

func TestObjectServiceUploadRecoversFromAmbiguousCommit(t *testing.T) {
	const (
		key      = "documents/report.txt"
		body     = "Hello Minigo"
		nodeID   = "node-1"
		nodeAddr = "http://localhost:19001"
	)

	// Start a real Coordinator.
	coordinatorServer := httptest.NewServer(coordinator.New())
	defer coordinatorServer.Close()

	// Register a real storage node in the Coordinator.
	registerBody := strings.NewReader(`{
		"id": "node-1",
		"address": "http://localhost:19001",
		"data_dir": "./data-node-1",
		"total_bytes": 1000,
		"free_bytes": 1000,
		"observed_at": "2026-12-07T00:00:00Z"
	}`)

	registerReq, err := http.NewRequest(
		http.MethodPost,
		coordinatorServer.URL+"/nodes/register",
		registerBody,
	)
	if err != nil {
		t.Fatalf("create node registration request: %v", err)
	}
	registerReq.Header.Set("Content-Type", "application/json")

	registerResp, err := http.DefaultClient.Do(registerReq)
	if err != nil {
		t.Fatalf("register node: %v", err)
	}
	defer registerResp.Body.Close()

	if registerResp.StatusCode != http.StatusCreated {
		responseBody, _ := io.ReadAll(registerResp.Body)
		t.Fatalf(
			"register node: unexpected status %d: %s",
			registerResp.StatusCode,
			responseBody,
		)
	}

	// Forward the first Commit to the real Coordinator, but drop its response.
	transport := &dropFirstCommitResponseTransport{
		base:          http.DefaultTransport,
		dropResponses: 1,
	}

	httpClient := &http.Client{
		Transport: transport,
		Timeout:   5 * time.Second,
	}

	placement, err := coordinatorclient.NewClient(
		coordinatorServer.URL,
		httpClient,
	)
	if err != nil {
		t.Fatalf("placement error: %v", err)
	}
	node := coordinator.Node{
		ID:      nodeID,
		Address: nodeAddr,
		Status:  "online",
	}

	nodes := &testNodeProvider{
		node: node,
	}

	info := storage.ObjectInfo{
		Key:          key,
		Filename:     "report.txt",
		ContentType:  "text/plain",
		Size:         int64(len(body)),
		Checksum:     strings.Repeat("a", 64),
		LastModified: time.Now().UTC(),
	}

	catalog := &testObjectCatalog{
		getErr: internalErrors.ErrObjectRecordNotFound,
	}

	nodeClient := &testStorageNodeClient{
		info: info,
	}

	service, err := NewObjectService(
		placement,
		nodes,
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	got, uploadErr := service.Upload(
		context.Background(),
		key,
		int64(len(body)),
		storage.ObjectMetadata{
			Filename:    "report.txt",
			ContentType: "text/plain",
		},
		strings.NewReader(body),
	)

	if uploadErr != nil {
		t.Errorf("Upload should recover after ambiguous Commit: %v", uploadErr)
	}

	if got != info {
		t.Errorf(
			"unexpected object info:\n got: %#v\nwant: %#v",
			got,
			info,
		)
	}

	if calls := transport.Calls(); calls != 2 {
		t.Errorf("expected 2 Commit requests, got %d", calls)
	}

	if !nodeClient.putCalled {
		t.Error("expected storage node Put to be called")
	}

	if nodeClient.deleteCall {
		t.Error("storage node object must not be deleted after successful Commit recovery")
	}

	if !catalog.stored {
		t.Error("expected object record to remain stored")
	}

	if catalog.deleted {
		t.Error("catalog record must not be deleted after successful Commit recovery")
	}

	if catalog.record.NodeID != nodeID {
		t.Errorf(
			"unexpected catalog NodeID: got %q, want %q",
			catalog.record.NodeID,
			nodeID,
		)
	}

	// Verify actual Coordinator capacity accounting.
	registeredNode, err := placement.GetNode(context.Background(), nodeID)
	if err != nil {
		t.Fatalf("get node after upload: %v", err)
	}

	if registeredNode.ReservedBytes != 0 {
		t.Errorf(
			"expected ReservedBytes=0, got %d",
			registeredNode.ReservedBytes,
		)
	}

	if registeredNode.CommittedBytes != int64(len(body)) {
		t.Errorf(
			"expected CommittedBytes=%d, got %d",
			len(body),
			registeredNode.CommittedBytes,
		)
	}

	// Ensure the test really exercised the ambiguous response scenario.
	if transport.Calls() < 1 {
		t.Fatal("expected at least one Commit request")
	}

	_ = json.Valid
}
func TestObjectServiceUploadPreservesObjectWhenCommitOutcomeRemainsUnknown(t *testing.T) {
	const (
		key      = "documents/report.txt"
		body     = "Hello Minigo"
		nodeID   = "node-1"
		nodeAddr = "http://localhost:19001"
	)

	// Start a real Coordinator.
	coordinatorServer := httptest.NewServer(coordinator.New())
	defer coordinatorServer.Close()

	// Register a real storage node in the Coordinator.
	registerBody := strings.NewReader(`{
		"id": "node-1",
		"address": "http://localhost:19001",
		"data_dir": "./data-node-1",
		"total_bytes": 1000,
		"free_bytes": 1000,
		"observed_at": "2026-12-07T00:00:00Z"
	}`)

	registerReq, err := http.NewRequest(
		http.MethodPost,
		coordinatorServer.URL+"/nodes/register",
		registerBody,
	)
	if err != nil {
		t.Fatalf("create node registration request: %v", err)
	}
	registerReq.Header.Set("Content-Type", "application/json")

	registerResp, err := http.DefaultClient.Do(registerReq)
	if err != nil {
		t.Fatalf("register node: %v", err)
	}
	defer registerResp.Body.Close()

	if registerResp.StatusCode != http.StatusCreated {
		responseBody, _ := io.ReadAll(registerResp.Body)
		t.Fatalf(
			"register node: unexpected status %d: %s",
			registerResp.StatusCode,
			responseBody,
		)
	}
	// Forward both Commit requests to the real Coordinator, but drop both responses.
	transport := &dropFirstCommitResponseTransport{
		base:          http.DefaultTransport,
		dropResponses: 2,
	}

	httpClient := &http.Client{
		Transport: transport,
		Timeout:   5 * time.Second,
	}

	placement, err := coordinatorclient.NewClient(
		coordinatorServer.URL,
		httpClient,
	)
	if err != nil {
		t.Fatalf("placement error: %v", err)
	}
	node := coordinator.Node{
		ID:      nodeID,
		Address: nodeAddr,
		Status:  "online",
	}

	nodes := &testNodeProvider{
		node: node,
	}

	info := storage.ObjectInfo{
		Key:          key,
		Filename:     "report.txt",
		ContentType:  "text/plain",
		Size:         int64(len(body)),
		Checksum:     strings.Repeat("a", 64),
		LastModified: time.Now().UTC(),
	}

	catalog := &testObjectCatalog{
		getErr: internalErrors.ErrObjectRecordNotFound,
	}

	nodeClient := &testStorageNodeClient{
		info: info,
	}

	service, err := NewObjectService(
		placement,
		nodes,
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	got, uploadErr := service.Upload(
		context.Background(),
		key,
		int64(len(body)),
		storage.ObjectMetadata{
			Filename:    "report.txt",
			ContentType: "text/plain",
		},
		strings.NewReader(body),
	)

	if uploadErr == nil {
		t.Fatal("expected an error because both Commit responses were lost")
	}

	if got != (storage.ObjectInfo{}) {
		t.Errorf("expected empty object info, got: %#v", got)
	}

	if calls := transport.Calls(); calls != 2 {
		t.Errorf("expected 2 Commit requests, got %d", calls)
	}

	if !nodeClient.putCalled {
		t.Error("expected storage node Put to be called")
	}

	if nodeClient.deleteCall {
		t.Error("object must be preserved while Commit outcome is unknown")
	}

	if !catalog.stored {
		t.Error("expected object record to remain stored")
	}

	if catalog.deleted {
		t.Error("catalog record must be preserved while Commit outcome is unknown")
	}

	if catalog.record.NodeID != nodeID {
		t.Errorf(
			"unexpected catalog NodeID: got %q, want %q",
			catalog.record.NodeID,
			nodeID,
		)
	}
	// Verify actual Coordinator capacity accounting.
	registeredNode, err := placement.GetNode(context.Background(), nodeID)
	if err != nil {
		t.Fatalf("get node after upload: %v", err)
	}

	if registeredNode.ReservedBytes != 0 {
		t.Errorf(
			"expected ReservedBytes=0, got %d",
			registeredNode.ReservedBytes,
		)
	}

	if registeredNode.CommittedBytes != int64(len(body)) {
		t.Errorf(
			"expected CommittedBytes=%d, got %d",
			len(body),
			registeredNode.CommittedBytes,
		)
	}

	// Ensure the test really exercised the ambiguous response scenario.
	if transport.Calls() < 1 {
		t.Fatal("expected at least one Commit request")
	}

	_ = json.Valid
}

type dropPutResponseTransport struct {
	base http.RoundTripper

	putCalls       int
	deleteCalls    int
	putUploadID    string
	deleteUploadID string
}

func (t *dropPutResponseTransport) RoundTrip(
	req *http.Request,
) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}

	if req.Method == http.MethodPut {
		t.putCalls++
		t.putUploadID = req.Header.Get("X-Upload-ID")

		// Node has already stored the object.
		// Simulate losing the successful HTTP response.
		_ = resp.Body.Close()

		return nil, errors.New("simulated lost PUT response")
	}

	if req.Method == http.MethodDelete &&
		req.Header.Get("X-Upload-ID") != "" {
		t.deleteCalls++
		t.deleteUploadID = req.Header.Get("X-Upload-ID")
	}

	return resp, nil
}
func TestObjectServiceUploadCleansUpAfterLostPutResponse(t *testing.T) {
	const (
		key  = "documents/report.txt"
		body = "Hello Minigo"
	)

	// Real Coordinator.
	coordinatorServer := httptest.NewServer(coordinator.New())
	defer coordinatorServer.Close()

	// Real Disk Engine.
	engine, err := disk.New(t.TempDir())
	if err != nil {
		t.Fatalf("create disk engine: %v", err)
	}
	t.Cleanup(func() {
		if err := engine.Close(); err != nil {
			t.Errorf("close storage engine: %v", err)
		}
	})
	// Real Node HTTP server.
	storageNodeServer, err := nodeServer.New(engine)
	if err != nil {
		t.Fatalf("create storage node: %v", err)
	}

	httpNodeServer := httptest.NewServer(storageNodeServer)
	defer httpNodeServer.Close()

	node := coordinator.Node{
		ID:      "node-1",
		Address: httpNodeServer.URL,
		Status:  "online",
	}

	// Register the real Node in the Coordinator.
	registerBody := strings.NewReader(
		`{"id":"node-1","address":"` + httpNodeServer.URL +
			`","data_dir":"./data-node-1","total_bytes":1000000,"free_bytes":1000000,"observed_at": "2026-12-07T00:00:00Z"}`,
	)

	registerReq, err := http.NewRequest(
		http.MethodPost,
		coordinatorServer.URL+"/nodes/register",
		registerBody,
	)
	if err != nil {
		t.Fatalf("create registration request: %v", err)
	}

	registerReq.Header.Set("Content-Type", "application/json")

	registerResp, err := http.DefaultClient.Do(registerReq)
	if err != nil {
		t.Fatalf("register node: %v", err)
	}

	_ = registerResp.Body.Close()

	if registerResp.StatusCode != http.StatusCreated {
		t.Fatalf(
			"unexpected registration status: %d",
			registerResp.StatusCode,
		)
	}

	// Real Coordinator client.
	placement, err := coordinatorclient.NewClient(
		coordinatorServer.URL,
		nil,
	)
	if err != nil {
		t.Fatalf("create placement client: %v", err)
	}

	// Drop the PUT response, but allow conditional DELETE.
	transport := &dropPutResponseTransport{
		base: http.DefaultTransport,
	}

	httpClient := &http.Client{
		Transport: transport,
		Timeout:   5 * time.Second,
	}

	nodeClient := NewHTTPStorageNodeClient(httpClient)
	service, err := NewObjectService(
		placement,
		&testNodeProvider{node: node},
		placement,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, uploadErr := service.Upload(
		context.Background(),
		key,
		int64(len(body)),
		storage.ObjectMetadata{
			Filename:    "report.txt",
			ContentType: "text/plain",
		},
		strings.NewReader(body),
	)

	if uploadErr == nil {
		t.Fatal("expected error after losing PUT response")
	}

	// Verify that the real Node received and processed PUT.
	if transport.putCalls != 1 {
		t.Fatalf("expected 1 PUT request, got %d", transport.putCalls)
	}

	// Verify conditional cleanup was attempted.
	if transport.deleteCalls != 1 {
		t.Fatalf(
			"expected 1 conditional DELETE request, got %d",
			transport.deleteCalls,
		)
	}

	if transport.putUploadID == "" {
		t.Fatal("PUT request has empty UploadID")
	}

	if transport.deleteUploadID != transport.putUploadID {
		t.Fatalf(
			"UploadID mismatch: PUT=%q DELETE=%q",
			transport.putUploadID,
			transport.deleteUploadID,
		)
	}

	// Verify the object is actually gone from the real Disk Engine.
	_, err = engine.Stat(context.Background(), key)
	if !errors.Is(err, storage.ErrObjectNotFound) {
		t.Fatalf(
			"expected object to be removed from disk, got: %v",
			err,
		)
	}

	_, catalogErr := placement.Get(
		context.Background(),
		key,
	)

	if !errors.Is(catalogErr, internalErrors.ErrObjectRecordNotFound) {
		t.Fatalf(
			"expected object record to be absent from Coordinator catalog, got: %v",
			catalogErr,
		)
	}

	// Verify Coordinator reservation was released.
	registeredNode, err := placement.GetNode(
		context.Background(),
		node.ID,
	)
	if err != nil {
		t.Fatalf("get registered node: %v", err)
	}

	if registeredNode.ReservedBytes != 0 {
		t.Errorf(
			"expected ReservedBytes=0, got %d",
			registeredNode.ReservedBytes,
		)
	}

	if registeredNode.CommittedBytes != 0 {
		t.Errorf(
			"expected CommittedBytes=0, got %d",
			registeredNode.CommittedBytes,
		)
	}
}
