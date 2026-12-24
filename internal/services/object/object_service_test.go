package object

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"minigo/internal/coordinator"
	internalErrors "minigo/internal/internalErrors"
	"minigo/pkg/storage"
)

type testReadCloser struct {
	io.Reader
	closed bool
}

func (r *testReadCloser) Close() error {
	r.closed = true
	return nil
}
func (p *testPlacementManager) Reserve(
	ctx context.Context,
	key string,
	size int64,
	replicas int,
) (coordinator.Reservation, []coordinator.Node, error) {
	p.reserveCalled = true
	if p.reserveErr != nil {
		return coordinator.Reservation{}, nil, p.reserveErr
	}
	if p.afterReserve != nil {
		p.afterReserve()
	}
	return p.reservation, p.nodes, nil
}

func (p *testPlacementManager) CommitReservation(
	ctx context.Context,
	id string,
) (coordinator.Reservation, error) {
	if err := ctx.Err(); err != nil {
		return coordinator.Reservation{}, err
	}
	if p.commitErr != nil {
		return coordinator.Reservation{}, p.commitErr
	}

	p.committed = true
	return p.reservation, nil
}

func (p *testPlacementManager) CancelReservation(
	ctx context.Context,
	id string,
) error {
	p.cancelled = true
	return nil
}

type testNodeProvider struct {
	node  coordinator.Node
	nodes map[string]coordinator.Node
	err   error
	calls []string
}

func (n *testNodeProvider) GetNode(
	ctx context.Context,
	id string,
) (coordinator.Node, error) {
	if err := ctx.Err(); err != nil {
		return coordinator.Node{}, err
	}

	n.calls = append(n.calls, id)

	if n.err != nil {
		return coordinator.Node{}, n.err
	}

	if node, ok := n.nodes[id]; ok {
		return node, nil
	}
	return n.node, nil
}

type testObjectCatalog struct {
	record              ObjectRecord
	getErr              error
	storeErr            error
	stored              bool
	deleted             bool
	afterStore          func()
	deleteCtxErr        error
	markDeletingErr     error
	deleteIfMatchErr    error
	markDeletingCalled  bool
	deleteIfMatchCalled bool
	records             map[string]ObjectRecord
	markDeletingCalls   []string
	deleteIfMatchCalls  []string
	listDeletingCalled  bool
}

func (c *testObjectCatalog) Get(
	ctx context.Context,
	key string,
) (ObjectRecord, error) {
	if err := ctx.Err(); err != nil {
		return ObjectRecord{}, err
	}

	if c.records != nil {
		record, ok := c.records[key]
		if !ok {
			return ObjectRecord{}, internalErrors.ErrObjectRecordNotFound
		}
		return record, nil
	}

	return c.record, c.getErr
}

func (c *testObjectCatalog) Store(
	ctx context.Context,
	key string,
	record ObjectRecord,
) error {
	if c.storeErr != nil {
		return c.storeErr
	}
	c.record = record
	c.stored = true
	return nil
}
func (c *testObjectCatalog) Delete(
	ctx context.Context,
	key string,
) error {
	if err := ctx.Err(); err != nil {
		c.deleteCtxErr = err
		return err
	}

	c.deleted = true
	c.deleteCtxErr = nil
	return nil
}
func (c *testObjectCatalog) StoreIfAbsent(
	ctx context.Context,
	key string,
	record ObjectRecord,
) error {
	if c.storeErr != nil {
		return c.storeErr
	}

	c.record = record
	c.stored = true
	if c.afterStore != nil {
		c.afterStore()
	}
	return nil
}
func (c *testObjectCatalog) MarkDeleting(
	ctx context.Context,
	key string,
	expected ObjectRecord,
) error {
	c.markDeletingCalled = true
	c.markDeletingCalls = append(c.markDeletingCalls, key)

	if err := ctx.Err(); err != nil {
		return err
	}

	if c.markDeletingErr != nil {
		return c.markDeletingErr
	}

	if c.records != nil {
		record, ok := c.records[key]
		if !ok {
			return internalErrors.ErrObjectRecordNotFound
		}

		record.Status = coordinator.ObjectStatusDeleting
		c.records[key] = record
		return nil
	}

	if c.record.Info.Key != key {
		return internalErrors.ErrObjectRecordNotFound
	}

	c.record.Status = coordinator.ObjectStatusDeleting
	return nil
}
func (c *testObjectCatalog) DeleteIfMatch(
	ctx context.Context,
	key string,
	expected ObjectRecord,
) error {
	c.deleteIfMatchCalled = true
	c.deleteIfMatchCalls = append(c.deleteIfMatchCalls, key)

	if err := ctx.Err(); err != nil {
		return err
	}

	if c.deleteIfMatchErr != nil {
		return c.deleteIfMatchErr
	}

	if c.records != nil {
		record, ok := c.records[key]
		if !ok {
			return internalErrors.ErrObjectRecordNotFound
		}

		if record.Status != coordinator.ObjectStatusDeleting {
			return internalErrors.ErrObjectRecordConflict
		}

		delete(c.records, key)
		c.deleted = true
		return nil
	}

	if c.record.Info.Key != key {
		return internalErrors.ErrObjectRecordNotFound
	}

	if c.record.Status != coordinator.ObjectStatusDeleting {
		return internalErrors.ErrObjectRecordConflict
	}

	c.deleted = true
	return nil
}
func (c *testObjectCatalog) ListDeleting(
	ctx context.Context,
) ([]ObjectRecord, error) {
	c.listDeletingCalled = true

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if c.records != nil {
		result := make([]ObjectRecord, 0)

		for _, record := range c.records {
			if record.Status == coordinator.ObjectStatusDeleting {
				result = append(result, record)
			}
		}

		return result, nil
	}

	if c.record.Status == coordinator.ObjectStatusDeleting {
		return []ObjectRecord{c.record}, nil
	}

	return []ObjectRecord{}, nil
}

type testPlacementManager struct {
	reservation   coordinator.Reservation
	nodes         []coordinator.Node
	committed     bool
	cancelled     bool
	commitErr     error
	reserveCalled bool
	reserveErr    error
	afterReserve  func()
}
type testStorageNodeClient struct {
	info                 storage.ObjectInfo
	putErr               error
	deleteErr            error
	putCalled            bool
	deleteCall           bool
	metadata             storage.ObjectMetadata
	deleteIfUploadIDErr  error
	deleteIfUploadIDCall bool
	deleteUploadID       string
	getReader            io.ReadCloser
	getInfo              storage.ObjectInfo
	getErr               error
	statInfo             storage.ObjectInfo
	statErr              error
	getCalled            bool
	statCalled           bool
	deleteErrByKey       map[string]error
	deleteCalls          []string
}

func (c *testStorageNodeClient) Put(
	ctx context.Context,
	node coordinator.Node,
	key string,
	metadata storage.ObjectMetadata,
	source io.Reader,
) (storage.ObjectInfo, error) {
	c.putCalled = true
	c.metadata = metadata
	if c.putErr != nil {
		return storage.ObjectInfo{}, c.putErr
	}

	if _, err := io.ReadAll(source); err != nil {
		return storage.ObjectInfo{}, err
	}

	return c.info, nil
}
func (c *testStorageNodeClient) DeleteIfUploadID(
	ctx context.Context,
	node coordinator.Node,
	key string,
	uploadID string,
) error {
	c.deleteIfUploadIDCall = true
	c.deleteUploadID = uploadID
	return c.deleteIfUploadIDErr
}
func (c *testStorageNodeClient) Get(
	ctx context.Context,
	node coordinator.Node,
	key string,
) (io.ReadCloser, storage.ObjectInfo, error) {
	if c.getErr != nil {
		return nil, storage.ObjectInfo{}, c.getErr
	}
	c.getCalled = true
	return c.getReader, c.getInfo, nil
}
func (c *testStorageNodeClient) Stat(
	ctx context.Context,
	node coordinator.Node,
	key string,
) (storage.ObjectInfo, error) {
	if c.statErr != nil {
		return storage.ObjectInfo{}, c.statErr
	}
	c.statCalled = true
	return c.statInfo, nil
}
func (c *testStorageNodeClient) Delete(
	ctx context.Context,
	node coordinator.Node,
	key string,
) error {
	c.deleteCall = true
	c.deleteCalls = append(c.deleteCalls, key)

	if err := ctx.Err(); err != nil {
		return err
	}

	if err, ok := c.deleteErrByKey[key]; ok {
		return err
	}

	return c.deleteErr
}
func TestObjectServiceUploadSuccess(t *testing.T) {
	const (
		key  = "documents/report.txt"
		body = "Hello Minigo"
	)

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	reservation := coordinator.Reservation{
		ID:            "reservation-1",
		ObjectKey:     key,
		RequiredBytes: int64(len(body)),
		Replicas:      1,
		NodeIDs:       []string{node.ID},
		Status:        coordinator.ReservationPending,
		CreatedAt:     time.Now().UTC(),
		ExpiresAt:     time.Now().UTC().Add(time.Minute),
	}

	info := storage.ObjectInfo{
		Key:          key,
		Filename:     "report.txt",
		ContentType:  "text/plain",
		Size:         int64(len(body)),
		Checksum:     strings.Repeat("a", 64),
		LastModified: time.Now().UTC(),
	}

	placement := &testPlacementManager{
		reservation: reservation,
		nodes:       []coordinator.Node{node},
	}

	nodes := &testNodeProvider{node: node}

	catalog := &testObjectCatalog{
		getErr: internalErrors.ErrObjectRecordNotFound,
	}

	nodeClient := &testStorageNodeClient{info: info}

	service, err := NewObjectService(
		placement,
		nodes,
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	got, err := service.Upload(
		context.Background(),
		key,
		int64(len(body)),
		storage.ObjectMetadata{
			Filename:    "report.txt",
			ContentType: "text/plain",
		},
		strings.NewReader(body),
	)
	if err != nil {
		t.Fatalf("Upload returned error: %v", err)
	}

	if got != info {
		t.Fatalf("unexpected object info:\n got: %#v\nwant: %#v", got, info)
	}

	if !nodeClient.putCalled {
		t.Fatal("expected storage node Put to be called")
	}

	if !catalog.stored {
		t.Fatal("expected object record to be stored")
	}

	if catalog.record.NodeID != node.ID {
		t.Fatalf("unexpected node ID: got %q, want %q", catalog.record.NodeID, node.ID)
	}

	if !placement.committed {
		t.Fatal("expected reservation to be committed")
	}

	if placement.cancelled {
		t.Fatal("reservation should not be cancelled after successful upload")
	}

	if nodeClient.deleteCall {
		t.Fatal("object should not be deleted after successful upload")
	}
}
func TestObjectServiceUploadAlreadyExists(t *testing.T) {
	const key = "documents/report.txt"

	placement := &testPlacementManager{}
	catalog := &testObjectCatalog{
		getErr: nil,
		record: ObjectRecord{
			Info:   storage.ObjectInfo{Key: key},
			NodeID: "node-1",
		},
	}
	nodeClient := &testStorageNodeClient{}

	service, err := NewObjectService(
		placement,
		&testNodeProvider{},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, err = service.Upload(
		context.Background(),
		key,
		12,
		storage.ObjectMetadata{},
		strings.NewReader("Hello Minigo"),
	)

	if !errors.Is(err, storage.ErrObjectAlreadyExists) {
		t.Fatalf(
			"expected ErrObjectAlreadyExists, got: %v",
			err,
		)
	}

	if placement.reserveCalled {
		t.Fatal("reservation should not be requested for an existing object")
	}

	if nodeClient.putCalled {
		t.Fatal("storage node Put should not be called")
	}

	if catalog.stored {
		t.Fatal("catalog should not be modified")
	}
}
func TestObjectServiceUploadCatalogError(t *testing.T) {
	const key = "documents/report.txt"

	catalogErr := errors.New("catalog database unavailable")

	placement := &testPlacementManager{}
	catalog := &testObjectCatalog{
		getErr: catalogErr,
	}
	nodeClient := &testStorageNodeClient{}

	service, err := NewObjectService(
		placement,
		&testNodeProvider{},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, err = service.Upload(
		context.Background(),
		key,
		12,
		storage.ObjectMetadata{},
		strings.NewReader("Hello Minigo"),
	)

	if !errors.Is(err, catalogErr) {
		t.Fatalf("expected catalog error, got: %v", err)
	}

	if placement.reserveCalled {
		t.Fatal("reservation should not be requested when catalog lookup fails")
	}

	if nodeClient.putCalled {
		t.Fatal("storage node Put should not be called")
	}

	if catalog.stored {
		t.Fatal("catalog should not be modified")
	}
}
func TestObjectServiceUploadReservationError(t *testing.T) {
	const key = "documents/report.txt"

	reserveErr := errors.New("insufficient storage capacity")

	placement := &testPlacementManager{
		reserveErr: reserveErr,
	}
	catalog := &testObjectCatalog{
		getErr: internalErrors.ErrObjectRecordNotFound,
	}
	nodeClient := &testStorageNodeClient{}

	service, err := NewObjectService(
		placement,
		&testNodeProvider{},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, err = service.Upload(
		context.Background(),
		key,
		12,
		storage.ObjectMetadata{},
		strings.NewReader("Hello Minigo"),
	)

	if !errors.Is(err, reserveErr) {
		t.Fatalf("expected reservation error, got: %v", err)
	}

	if !placement.reserveCalled {
		t.Fatal("expected reservation to be requested")
	}

	if nodeClient.putCalled {
		t.Fatal("storage node Put should not be called")
	}

	if catalog.stored {
		t.Fatal("catalog should not be modified")
	}
}
func TestObjectServiceUploadInvalidPlacement(t *testing.T) {
	const key = "documents/report.txt"

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	placement := &testPlacementManager{
		reservation: coordinator.Reservation{
			ID:            "reservation-1",
			ObjectKey:     key,
			RequiredBytes: 12,
			Replicas:      1,
			NodeIDs:       []string{"node-2"},
			Status:        coordinator.ReservationPending,
		},
		nodes: []coordinator.Node{node},
	}

	catalog := &testObjectCatalog{
		getErr: internalErrors.ErrObjectRecordNotFound,
	}
	nodeClient := &testStorageNodeClient{}

	service, err := NewObjectService(
		placement,
		&testNodeProvider{node: node},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, err = service.Upload(
		context.Background(),
		key,
		12,
		storage.ObjectMetadata{},
		strings.NewReader("Hello Minigo"),
	)

	if !errors.Is(err, ErrInvalidPlacement) {
		t.Fatalf("expected ErrInvalidPlacement, got: %v", err)
	}

	if !placement.cancelled {
		t.Fatal("invalid reservation should be cancelled")
	}

	if nodeClient.putCalled {
		t.Fatal("storage node Put should not be called")
	}

	if catalog.stored {
		t.Fatal("catalog should not be modified")
	}
}
func TestObjectServiceUploadNodeLookupError(t *testing.T) {
	const key = "documents/report.txt"

	nodeErr := errors.New("node not found")

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	placement := &testPlacementManager{
		reservation: coordinator.Reservation{
			ID:            "reservation-1",
			ObjectKey:     key,
			RequiredBytes: 12,
			Replicas:      1,
			NodeIDs:       []string{node.ID},
			Status:        coordinator.ReservationPending,
		},
		nodes: []coordinator.Node{node},
	}

	catalog := &testObjectCatalog{
		getErr: internalErrors.ErrObjectRecordNotFound,
	}
	nodeClient := &testStorageNodeClient{}

	service, err := NewObjectService(
		placement,
		&testNodeProvider{err: nodeErr},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, err = service.Upload(
		context.Background(),
		key,
		12,
		storage.ObjectMetadata{},
		strings.NewReader("Hello Minigo"),
	)

	if !errors.Is(err, nodeErr) {
		t.Fatalf("expected node lookup error, got: %v", err)
	}

	if !placement.cancelled {
		t.Fatal("reservation should be cancelled after node lookup failure")
	}

	if nodeClient.putCalled {
		t.Fatal("storage node Put should not be called")
	}

	if catalog.stored {
		t.Fatal("catalog should not be modified")
	}
}
func TestObjectServiceUploadOfflineNode(t *testing.T) {
	const key = "documents/report.txt"

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "offline",
	}

	placement := &testPlacementManager{
		reservation: coordinator.Reservation{
			ID:            "reservation-1",
			ObjectKey:     key,
			RequiredBytes: 12,
			Replicas:      1,
			NodeIDs:       []string{node.ID},
			Status:        coordinator.ReservationPending,
		},
		nodes: []coordinator.Node{node},
	}

	catalog := &testObjectCatalog{
		getErr: internalErrors.ErrObjectRecordNotFound,
	}
	nodeClient := &testStorageNodeClient{}

	service, err := NewObjectService(
		placement,
		&testNodeProvider{node: node},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, err = service.Upload(
		context.Background(),
		key,
		12,
		storage.ObjectMetadata{},
		strings.NewReader("Hello Minigo"),
	)

	if !errors.Is(err, ErrStorageNodeOffline) {
		t.Fatalf("expected ErrStorageNodeOffline, got: %v", err)
	}

	if !placement.cancelled {
		t.Fatal("reservation should be cancelled for an offline node")
	}

	if nodeClient.putCalled {
		t.Fatal("storage node Put should not be called")
	}

	if catalog.stored {
		t.Fatal("catalog should not be modified")
	}
}
func TestObjectServiceUploadNodeWithoutID(t *testing.T) {
	const key = "documents/report.txt"

	node := coordinator.Node{
		ID:      "",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	placement := &testPlacementManager{
		reservation: coordinator.Reservation{
			ID:            "reservation-1",
			ObjectKey:     key,
			RequiredBytes: 12,
			Replicas:      1,
			NodeIDs:       []string{node.ID},
			Status:        coordinator.ReservationPending,
		},
		nodes: []coordinator.Node{node},
	}

	catalog := &testObjectCatalog{
		getErr: internalErrors.ErrObjectRecordNotFound,
	}
	nodeClient := &testStorageNodeClient{}

	service, err := NewObjectService(
		placement,
		&testNodeProvider{node: node},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, err = service.Upload(
		context.Background(),
		key,
		12,
		storage.ObjectMetadata{},
		strings.NewReader("Hello Minigo"),
	)

	if !errors.Is(err, ErrInvalidPlacement) {
		t.Fatalf("expected ErrInvalidPlacement, got: %v", err)
	}

	if !placement.cancelled {
		t.Fatal("reservation should be cancelled for a node without ID")
	}

	if nodeClient.putCalled {
		t.Fatal("storage node Put should not be called")
	}

	if catalog.stored {
		t.Fatal("catalog should not be modified")
	}
}
func TestObjectServiceUploadNodeWithoutAddress(t *testing.T) {
	const key = "documents/report.txt"

	node := coordinator.Node{
		ID:      "node-1",
		Address: "",
		Status:  "online",
	}

	placement := &testPlacementManager{
		reservation: coordinator.Reservation{
			ID:            "reservation-1",
			ObjectKey:     key,
			RequiredBytes: 12,
			Replicas:      1,
			NodeIDs:       []string{node.ID},
			Status:        coordinator.ReservationPending,
		},
		nodes: []coordinator.Node{node},
	}

	catalog := &testObjectCatalog{
		getErr: internalErrors.ErrObjectRecordNotFound,
	}
	nodeClient := &testStorageNodeClient{}

	service, err := NewObjectService(
		placement,
		&testNodeProvider{node: node},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, err = service.Upload(
		context.Background(),
		key,
		12,
		storage.ObjectMetadata{},
		strings.NewReader("Hello Minigo"),
	)

	if !errors.Is(err, ErrStorageNodeOffline) {
		t.Fatalf("expected ErrStorageNodeOffline, got: %v", err)
	}

	if !placement.cancelled {
		t.Fatal("reservation should be cancelled for a node without address")
	}

	if nodeClient.putCalled {
		t.Fatal("storage node Put should not be called")
	}

	if catalog.stored {
		t.Fatal("catalog should not be modified")
	}
}
func TestObjectServiceUploadNodeIDMismatch(t *testing.T) {
	const key = "documents/report.txt"

	node := coordinator.Node{
		ID:      "node-2",
		Address: "http://localhost:9002",
		Status:  "online",
	}

	selectedNode := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	placement := &testPlacementManager{
		reservation: coordinator.Reservation{
			ID:            "reservation-1",
			ObjectKey:     key,
			RequiredBytes: 12,
			Replicas:      1,
			NodeIDs:       []string{selectedNode.ID},
			Status:        coordinator.ReservationPending,
		},
		nodes: []coordinator.Node{selectedNode},
	}

	catalog := &testObjectCatalog{
		getErr: internalErrors.ErrObjectRecordNotFound,
	}
	nodeClient := &testStorageNodeClient{}

	service, err := NewObjectService(
		placement,
		&testNodeProvider{node: node},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, err = service.Upload(
		context.Background(),
		key,
		12,
		storage.ObjectMetadata{},
		strings.NewReader("Hello Minigo"),
	)

	if !errors.Is(err, ErrStorageNodeOffline) {
		t.Fatalf("expected ErrStorageNodeOffline, got: %v", err)
	}

	if !placement.cancelled {
		t.Fatal("reservation should be cancelled when node ID does not match")
	}

	if nodeClient.putCalled {
		t.Fatal("storage node Put should not be called")
	}

	if catalog.stored {
		t.Fatal("catalog should not be modified")
	}
}
func TestObjectServiceUploadContextCancelledBeforeStart(t *testing.T) {
	const key = "documents/report.txt"

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	placement := &testPlacementManager{}
	catalog := &testObjectCatalog{
		getErr: internalErrors.ErrObjectRecordNotFound,
	}
	nodeClient := &testStorageNodeClient{}

	service, err := NewObjectService(
		placement,
		&testNodeProvider{},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, err = service.Upload(
		ctx,
		key,
		12,
		storage.ObjectMetadata{},
		strings.NewReader("Hello Minigo"),
	)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", err)
	}

	if placement.reserveCalled {
		t.Fatal("reservation should not be requested for a cancelled context")
	}

	if nodeClient.putCalled {
		t.Fatal("storage node Put should not be called")
	}

	if catalog.stored {
		t.Fatal("catalog should not be modified")
	}
}
func TestObjectServiceUploadContextCancelledAfterReservation(t *testing.T) {
	const key = "documents/report.txt"

	ctx, cancel := context.WithCancel(context.Background())

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	placement := &testPlacementManager{
		reservation: coordinator.Reservation{
			ID:            "reservation-1",
			ObjectKey:     key,
			RequiredBytes: 12,
			Replicas:      1,
			NodeIDs:       []string{node.ID},
			Status:        coordinator.ReservationPending,
		},
		nodes:        []coordinator.Node{node},
		afterReserve: cancel,
	}

	// بعد از رزرو ظرفیت، Context را لغو می‌کنیم.
	nodeProvider := &testNodeProvider{
		node: node,
	}

	catalog := &testObjectCatalog{
		getErr: internalErrors.ErrObjectRecordNotFound,
	}
	nodeClient := &testStorageNodeClient{}

	service, err := NewObjectService(
		placement,
		nodeProvider,
		catalog,
		nodeClient,
	)
	if err != nil {
		cancel()
		t.Fatalf("create object service: %v", err)
	}

	// لغو Context باید بعد از Reserve و قبل از Put اتفاق بیفتد.

	defer cancel()

	_, err = service.Upload(
		ctx,
		key,
		12,
		storage.ObjectMetadata{},
		strings.NewReader("Hello Minigo"),
	)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", err)
	}

	if !placement.cancelled {
		t.Fatal("reservation should be cancelled")
	}

	if nodeClient.putCalled {
		t.Fatal("storage node Put should not be called")
	}

	if catalog.stored {
		t.Fatal("catalog should not be modified")
	}
}
func TestObjectServiceUploadNodePutError(t *testing.T) {
	const key = "documents/report.txt"

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	putErr := errors.New("storage node unavailable")

	placement := &testPlacementManager{
		reservation: coordinator.Reservation{
			ID:            "reservation-1",
			ObjectKey:     key,
			RequiredBytes: 12,
			Replicas:      1,
			NodeIDs:       []string{node.ID},
			Status:        coordinator.ReservationPending,
		},
		nodes: []coordinator.Node{node},
	}

	catalog := &testObjectCatalog{
		getErr: internalErrors.ErrObjectRecordNotFound,
	}

	nodeClient := &testStorageNodeClient{
		putErr: putErr,
	}

	service, err := NewObjectService(
		placement,
		&testNodeProvider{node: node},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, err = service.Upload(
		context.Background(),
		key,
		12,
		storage.ObjectMetadata{},
		strings.NewReader("Hello Minigo"),
	)

	if !errors.Is(err, putErr) {
		t.Fatalf("expected Put error, got: %v", err)
	}

	if !placement.cancelled {
		t.Fatal("reservation should be cancelled after Put failure")
	}

	if placement.committed {
		t.Fatal("reservation should not be committed after Put failure")
	}

	if catalog.stored {
		t.Fatal("catalog should not be modified after Put failure")
	}

	if nodeClient.deleteCall {
		t.Fatal("cleanup Delete should not be called when Put returns an error")
	}
}
func TestObjectServiceUploadDefaultMetadata(t *testing.T) {
	const key = "documents/report.txt"
	const body = "Hello Minigo"

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	placement := &testPlacementManager{
		reservation: coordinator.Reservation{
			ID:            "reservation-1",
			ObjectKey:     key,
			RequiredBytes: int64(len(body)),
			Replicas:      1,
			NodeIDs:       []string{node.ID},
			Status:        coordinator.ReservationPending,
		},
		nodes: []coordinator.Node{node},
	}

	info := storage.ObjectInfo{
		Key:          key,
		Filename:     "report.txt",
		ContentType:  "application/octet-stream",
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
		&testNodeProvider{node: node},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, err = service.Upload(
		context.Background(),
		key,
		int64(len(body)),
		storage.ObjectMetadata{},
		strings.NewReader(body),
	)
	if err != nil {
		t.Fatalf("Upload returned error: %v", err)
	}

	if nodeClient.metadata.Filename != "report.txt" {
		t.Fatalf(
			"unexpected default filename: got %q, want %q",
			nodeClient.metadata.Filename,
			"report.txt",
		)
	}

	if nodeClient.metadata.ContentType != "application/octet-stream" {
		t.Fatalf(
			"unexpected default content type: got %q, want %q",
			nodeClient.metadata.ContentType,
			"application/octet-stream",
		)
	}
}
func TestObjectServiceUploadSizeMismatch(t *testing.T) {
	const (
		key  = "documents/report.txt"
		body = "Hello Minigo"
	)

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	placement := &testPlacementManager{
		reservation: coordinator.Reservation{
			ID:            "reservation-1",
			ObjectKey:     key,
			RequiredBytes: int64(len(body) - 1),
			Replicas:      1,
			NodeIDs:       []string{node.ID},
			Status:        coordinator.ReservationPending,
		},
		nodes: []coordinator.Node{node},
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
		&testNodeProvider{node: node},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, err = service.Upload(
		context.Background(),
		key,
		int64(len(body)-1),
		storage.ObjectMetadata{
			Filename:    "report.txt",
			ContentType: "text/plain",
		},
		strings.NewReader(body),
	)

	if !errors.Is(err, ErrObjectSizeMismatch) {
		t.Fatalf("expected ErrObjectSizeMismatch, got: %v", err)
	}

	if !nodeClient.deleteIfUploadIDCall {
		t.Fatal("expected cleanup DeleteIfUploadID to be called")
	}

	if nodeClient.deleteUploadID != "reservation-1" {
		t.Fatalf(
			"expected cleanup UploadID reservation-1, got %q",
			nodeClient.deleteUploadID,
		)
	}

	if !placement.cancelled {
		t.Fatal("reservation should be cancelled after size mismatch")
	}

	if placement.committed {
		t.Fatal("reservation should not be committed after size mismatch")
	}

	if catalog.stored {
		t.Fatal("catalog should not be modified after size mismatch")
	}
}
func TestObjectServiceUploadCatalogStoreError(t *testing.T) {
	const (
		key  = "documents/report.txt"
		body = "Hello Minigo"
	)

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	storeErr := errors.New("catalog write failed")

	placement := &testPlacementManager{
		reservation: coordinator.Reservation{
			ID:            "reservation-1",
			ObjectKey:     key,
			RequiredBytes: int64(len(body)),
			Replicas:      1,
			NodeIDs:       []string{node.ID},
			Status:        coordinator.ReservationPending,
		},
		nodes: []coordinator.Node{node},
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
		getErr:   internalErrors.ErrObjectRecordNotFound,
		storeErr: storeErr,
	}

	nodeClient := &testStorageNodeClient{
		info: info,
	}

	service, err := NewObjectService(
		placement,
		&testNodeProvider{node: node},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, err = service.Upload(
		context.Background(),
		key,
		int64(len(body)),
		storage.ObjectMetadata{
			Filename:    "report.txt",
			ContentType: "text/plain",
		},
		strings.NewReader(body),
	)

	if !errors.Is(err, storeErr) {
		t.Fatalf("expected catalog store error, got: %v", err)
	}

	if !nodeClient.deleteIfUploadIDCall {
		t.Fatal("expected cleanup DeleteIfUploadID to be called")
	}

	if nodeClient.deleteUploadID != "reservation-1" {
		t.Fatalf(
			"expected cleanup UploadID reservation-1, got %q",
			nodeClient.deleteUploadID,
		)
	}
	if !placement.cancelled {
		t.Fatal("reservation should be cancelled after catalog store failure")
	}

	if placement.committed {
		t.Fatal("reservation should not be committed after catalog store failure")
	}

	if catalog.stored {
		t.Fatal("catalog should not contain the object")
	}
}
func TestObjectServiceUploadCommitError(t *testing.T) {
	const (
		key  = "documents/report.txt"
		body = "Hello Minigo"
	)

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	commitErr := coordinator.ErrReservationNotPending
	placement := &testPlacementManager{
		reservation: coordinator.Reservation{
			ID:            "reservation-1",
			ObjectKey:     key,
			RequiredBytes: int64(len(body)),
			Replicas:      1,
			NodeIDs:       []string{node.ID},
			Status:        coordinator.ReservationPending,
		},
		nodes:     []coordinator.Node{node},
		commitErr: commitErr,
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
		&testNodeProvider{node: node},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, err = service.Upload(
		context.Background(),
		key,
		int64(len(body)),
		storage.ObjectMetadata{
			Filename:    "report.txt",
			ContentType: "text/plain",
		},
		strings.NewReader(body),
	)

	if !errors.Is(err, commitErr) {
		t.Fatalf("expected commit error, got: %v", err)
	}

	if !nodeClient.deleteIfUploadIDCall {
		t.Fatal("expected cleanup DeleteIfUploadID to be called")
	}

	if nodeClient.deleteUploadID != "reservation-1" {
		t.Fatalf(
			"expected cleanup UploadID reservation-1, got %q",
			nodeClient.deleteUploadID,
		)
	}
	if !catalog.deleted {
		t.Fatal("expected catalog record to be deleted")
	}

	if !placement.cancelled {
		t.Fatal("reservation should be cancelled after commit failure")
	}

	if placement.committed {
		t.Fatal("reservation should not be committed")
	}
}
func TestObjectServiceUploadCleanupError(t *testing.T) {
	const (
		key  = "documents/report.txt"
		body = "Hello Minigo"
	)

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	storeErr := errors.New("catalog write failed")
	deleteErr := errors.New("storage cleanup failed")

	placement := &testPlacementManager{
		reservation: coordinator.Reservation{
			ID:            "reservation-1",
			ObjectKey:     key,
			RequiredBytes: int64(len(body)),
			Replicas:      1,
			NodeIDs:       []string{node.ID},
			Status:        coordinator.ReservationPending,
		},
		nodes: []coordinator.Node{node},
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
		getErr:   internalErrors.ErrObjectRecordNotFound,
		storeErr: storeErr,
	}

	nodeClient := &testStorageNodeClient{
		info:                info,
		deleteIfUploadIDErr: deleteErr,
	}

	service, err := NewObjectService(
		placement,
		&testNodeProvider{node: node},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, err = service.Upload(
		context.Background(),
		key,
		int64(len(body)),
		storage.ObjectMetadata{
			Filename:    "report.txt",
			ContentType: "text/plain",
		},
		strings.NewReader(body),
	)

	if !errors.Is(err, storeErr) {
		t.Fatalf("expected catalog store error, got: %v", err)
	}

	if !errors.Is(err, deleteErr) {
		t.Fatalf("expected cleanup error, got: %v", err)
	}

	if !nodeClient.deleteIfUploadIDCall {
		t.Fatal("expected cleanup DeleteIfUploadID to be called")
	}

	if nodeClient.deleteUploadID != "reservation-1" {
		t.Fatalf(
			"expected cleanup UploadID reservation-1, got %q",
			nodeClient.deleteUploadID,
		)
	}

	if !placement.cancelled {
		t.Fatal("reservation should be cancelled")
	}

	if placement.committed {
		t.Fatal("reservation should not be committed")
	}
}
func TestObjectServiceUploadCatalogCleanupUsesIndependentContext(t *testing.T) {
	const (
		key  = "documents/report.txt"
		body = "Hello Minigo"
	)

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	placement := &testPlacementManager{
		reservation: coordinator.Reservation{
			ID:            "reservation-1",
			ObjectKey:     key,
			RequiredBytes: int64(len(body)),
			Replicas:      1,
			NodeIDs:       []string{node.ID},
			Status:        coordinator.ReservationPending,
		},
		nodes:     []coordinator.Node{node},
		commitErr: coordinator.ErrReservationNotPending,
	}

	info := storage.ObjectInfo{
		Key:          key,
		Filename:     "report.txt",
		ContentType:  "text/plain",
		Size:         int64(len(body)),
		Checksum:     strings.Repeat("a", 64),
		LastModified: time.Now().UTC(),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	catalog := &testObjectCatalog{
		getErr: internalErrors.ErrObjectRecordNotFound,
		afterStore: func() {
			cancel()
		},
	}

	nodeClient := &testStorageNodeClient{info: info}

	service, err := NewObjectService(
		placement,
		&testNodeProvider{node: node},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, uploadErr := service.Upload(
		ctx,
		key,
		int64(len(body)),
		storage.ObjectMetadata{
			Filename:    "report.txt",
			ContentType: "text/plain",
		},
		strings.NewReader(body),
	)

	if !errors.Is(uploadErr, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", uploadErr)
	}

	if !catalog.stored {
		t.Fatal("expected Catalog record to be stored before cancellation")
	}

	if !catalog.deleted {
		t.Fatal("expected Catalog compensation delete to succeed")
	}

	if catalog.deleteCtxErr != nil {
		t.Fatalf(
			"Catalog delete used a cancelled context: %v",
			catalog.deleteCtxErr,
		)
	}

	if !nodeClient.deleteIfUploadIDCall {
		t.Fatal("expected Node cleanup to be called")
	}

	if !placement.cancelled {
		t.Fatal("expected reservation cancellation")
	}
}
func TestObjectServiceDownloadMetadataSizeMismatch(t *testing.T) {
	const key = "documents/report.txt"

	catalogInfo := storage.ObjectInfo{
		Key:      key,
		Size:     100,
		Checksum: strings.Repeat("a", 64),
	}

	nodeInfo := catalogInfo
	nodeInfo.Size = 200

	reader := &testReadCloser{
		Reader: strings.NewReader("test"),
	}

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	service, err := NewObjectService(
		&testPlacementManager{},
		&testNodeProvider{node: node},
		&testObjectCatalog{
			record: ObjectRecord{
				Info:   catalogInfo,
				NodeID: node.ID,
			},
		},
		&testStorageNodeClient{
			getReader: reader,
			getInfo:   nodeInfo,
		},
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, _, err = service.Download(context.Background(), key)

	if !errors.Is(err, ErrObjectMetadataMismatch) {
		t.Fatalf("expected ErrObjectMetadataMismatch, got: %v", err)
	}

	if !reader.closed {
		t.Fatal("reader should be closed after metadata mismatch")
	}
}

func TestObjectServiceDownloadMetadataChecksumMismatch(t *testing.T) {
	const key = "documents/report.txt"

	catalogInfo := storage.ObjectInfo{
		Key:      key,
		Size:     100,
		Checksum: strings.Repeat("a", 64),
	}

	nodeInfo := catalogInfo
	nodeInfo.Checksum = strings.Repeat("b", 64)

	reader := &testReadCloser{
		Reader: strings.NewReader("test"),
	}

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	service, err := NewObjectService(
		&testPlacementManager{},
		&testNodeProvider{node: node},
		&testObjectCatalog{
			record: ObjectRecord{
				Info:   catalogInfo,
				NodeID: node.ID,
			},
		},
		&testStorageNodeClient{
			getReader: reader,
			getInfo:   nodeInfo,
		},
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, _, err = service.Download(context.Background(), key)

	if !errors.Is(err, ErrObjectMetadataMismatch) {
		t.Fatalf("expected ErrObjectMetadataMismatch, got: %v", err)
	}

	if !reader.closed {
		t.Fatal("reader should be closed after metadata mismatch")
	}
}

func TestObjectServiceStatMetadataSizeMismatch(t *testing.T) {
	const key = "documents/report.txt"

	catalogInfo := storage.ObjectInfo{
		Key:      key,
		Size:     100,
		Checksum: strings.Repeat("a", 64),
	}

	nodeInfo := catalogInfo
	nodeInfo.Size = 200

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	service, err := NewObjectService(
		&testPlacementManager{},
		&testNodeProvider{node: node},
		&testObjectCatalog{
			record: ObjectRecord{
				Info:   catalogInfo,
				NodeID: node.ID,
			},
		},
		&testStorageNodeClient{
			statInfo: nodeInfo,
		},
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, err = service.Stat(context.Background(), key)

	if !errors.Is(err, ErrObjectMetadataMismatch) {
		t.Fatalf("expected ErrObjectMetadataMismatch, got: %v", err)
	}
}

func TestObjectServiceStatMetadataChecksumMismatch(t *testing.T) {
	const key = "documents/report.txt"

	catalogInfo := storage.ObjectInfo{
		Key:      key,
		Size:     100,
		Checksum: strings.Repeat("a", 64),
	}

	nodeInfo := catalogInfo
	nodeInfo.Checksum = strings.Repeat("b", 64)

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	service, err := NewObjectService(
		&testPlacementManager{},
		&testNodeProvider{node: node},
		&testObjectCatalog{
			record: ObjectRecord{
				Info:   catalogInfo,
				NodeID: node.ID,
			},
		},
		&testStorageNodeClient{
			statInfo: nodeInfo,
		},
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, err = service.Stat(context.Background(), key)

	if !errors.Is(err, ErrObjectMetadataMismatch) {
		t.Fatalf("expected ErrObjectMetadataMismatch, got: %v", err)
	}
}

func TestObjectServiceMetadataMatchesCaseInsensitiveChecksum(t *testing.T) {
	const key = "documents/report.txt"

	catalogInfo := storage.ObjectInfo{
		Key:      key,
		Size:     100,
		Checksum: strings.Repeat("a", 64),
	}

	nodeInfo := catalogInfo
	nodeInfo.Checksum = strings.Repeat("A", 64)

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	t.Run("Download", func(t *testing.T) {
		reader := &testReadCloser{
			Reader: strings.NewReader("test"),
		}

		service, err := NewObjectService(
			&testPlacementManager{},
			&testNodeProvider{node: node},
			&testObjectCatalog{
				record: ObjectRecord{
					Info:   catalogInfo,
					NodeID: node.ID,
				},
			},
			&testStorageNodeClient{
				getReader: reader,
				getInfo:   nodeInfo,
			},
		)
		if err != nil {
			t.Fatalf("create object service: %v", err)
		}

		gotReader, gotInfo, err := service.Download(
			context.Background(),
			key,
		)
		if err != nil {
			t.Fatalf("Download returned error: %v", err)
		}

		if gotReader != reader {
			t.Fatal("Download returned an unexpected reader")
		}

		if gotInfo != nodeInfo {
			t.Fatalf("unexpected object info: got %#v, want %#v", gotInfo, nodeInfo)
		}

		if reader.closed {
			t.Fatal("reader should remain open after successful Download")
		}

		_ = gotReader.Close()
	})

	t.Run("Stat", func(t *testing.T) {
		service, err := NewObjectService(
			&testPlacementManager{},
			&testNodeProvider{node: node},
			&testObjectCatalog{
				record: ObjectRecord{
					Info:   catalogInfo,
					NodeID: node.ID,
				},
			},
			&testStorageNodeClient{
				statInfo: nodeInfo,
			},
		)
		if err != nil {
			t.Fatalf("create object service: %v", err)
		}

		got, err := service.Stat(context.Background(), key)
		if err != nil {
			t.Fatalf("Stat returned error: %v", err)
		}

		if got != nodeInfo {
			t.Fatalf("unexpected object info: got %#v, want %#v", got, nodeInfo)
		}
	})
}
func TestObjectServiceDownloadRejectsDeletingRecord(t *testing.T) {
	const key = "documents/report.txt"

	nodeClient := &testStorageNodeClient{}

	service, err := NewObjectService(
		&testPlacementManager{},
		&testNodeProvider{},
		&testObjectCatalog{
			record: ObjectRecord{
				Info: storage.ObjectInfo{
					Key: key,
				},
				NodeID: "node-1",
				Status: coordinator.ObjectStatusDeleting,
			},
		},
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, _, err = service.Download(context.Background(), key)

	if !errors.Is(err, storage.ErrObjectNotFound) {
		t.Fatalf("expected storage.ErrObjectNotFound, got: %v", err)
	}

	if nodeClient.getCalled {
		t.Fatal("storage node Get should not be called for deleting object")
	}
}
func TestObjectServiceStatRejectsDeletingRecord(t *testing.T) {
	const key = "documents/report.txt"

	nodeClient := &testStorageNodeClient{}

	service, err := NewObjectService(
		&testPlacementManager{},
		&testNodeProvider{},
		&testObjectCatalog{
			record: ObjectRecord{
				Info: storage.ObjectInfo{
					Key: key,
				},
				NodeID: "node-1",
				Status: coordinator.ObjectStatusDeleting,
			},
		},
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	_, err = service.Stat(context.Background(), key)

	if !errors.Is(err, storage.ErrObjectNotFound) {
		t.Fatalf("expected storage.ErrObjectNotFound, got: %v", err)
	}

	if nodeClient.statCalled {
		t.Fatal("storage node Stat should not be called for deleting object")
	}
}
func TestObjectServiceDeleteSuccess(t *testing.T) {
	const key = "documents/report.txt"

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     100,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: "node-1",
		Status: coordinator.ObjectStatusActive,
	}

	catalog := &testObjectCatalog{
		record: record,
	}

	nodeClient := &testStorageNodeClient{}

	service, err := NewObjectService(
		&testPlacementManager{},
		&testNodeProvider{node: node},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	err = service.Delete(context.Background(), key)
	if err != nil {
		t.Fatalf("delete object: %v", err)
	}

	if catalog.record.Status != coordinator.ObjectStatusDeleting {
		t.Fatalf(
			"expected catalog record status deleting, got %q",
			catalog.record.Status,
		)
	}

	if !nodeClient.deleteCall {
		t.Fatal("expected storage node Delete to be called")
	}

	if !catalog.deleted {
		t.Fatal("expected catalog record to be deleted")
	}
	if !catalog.markDeletingCalled {
		t.Fatal("expected catalog MarkDeleting to be called")
	}

	if !catalog.deleteIfMatchCalled {
		t.Fatal("expected catalog DeleteIfMatch to be called")
	}
}

func TestObjectServiceDeleteMarkDeletingFailure(t *testing.T) {
	const key = "documents/report.txt"

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     100,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: "node-1",
		Status: coordinator.ObjectStatusActive,
	}

	markErr := errors.New("catalog mark deleting failed")

	catalog := &testObjectCatalog{
		record:          record,
		markDeletingErr: markErr,
	}

	nodeClient := &testStorageNodeClient{}

	service, err := NewObjectService(
		&testPlacementManager{},
		&testNodeProvider{node: node},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	err = service.Delete(context.Background(), key)
	if !errors.Is(err, markErr) {
		t.Fatalf("expected mark deleting error, got: %v", err)
	}

	if !catalog.markDeletingCalled {
		t.Fatal("expected catalog MarkDeleting to be called")
	}

	if nodeClient.deleteCall {
		t.Fatal("storage node Delete must not be called")
	}

	if catalog.deleteIfMatchCalled {
		t.Fatal("catalog DeleteIfMatch must not be called")
	}

	if catalog.record.Status != coordinator.ObjectStatusActive {
		t.Fatalf(
			"expected record status active, got %q",
			catalog.record.Status,
		)
	}

	if catalog.deleted {
		t.Fatal("catalog record must not be deleted")
	}
}

func TestObjectServiceDeleteNodeFailure(t *testing.T) {
	const key = "documents/report.txt"

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     100,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: "node-1",
		Status: coordinator.ObjectStatusActive,
	}

	nodeErr := errors.New("storage node delete failed")

	catalog := &testObjectCatalog{
		record: record,
	}

	nodeClient := &testStorageNodeClient{
		deleteErr: nodeErr,
	}

	service, err := NewObjectService(
		&testPlacementManager{},
		&testNodeProvider{node: node},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	err = service.Delete(context.Background(), key)
	if !errors.Is(err, nodeErr) {
		t.Fatalf("expected node delete error, got: %v", err)
	}

	if !catalog.markDeletingCalled {
		t.Fatal("expected catalog MarkDeleting to be called")
	}

	if !nodeClient.deleteCall {
		t.Fatal("expected storage node Delete to be called")
	}

	if catalog.deleteIfMatchCalled {
		t.Fatal("catalog DeleteIfMatch must not be called")
	}

	if catalog.record.Status != coordinator.ObjectStatusDeleting {
		t.Fatalf(
			"expected record status deleting, got %q",
			catalog.record.Status,
		)
	}

	if catalog.deleted {
		t.Fatal("catalog record must remain available for recovery")
	}
}

func TestObjectServiceDeleteNodeNotFound(t *testing.T) {
	const key = "documents/report.txt"

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     100,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: "node-1",
		Status: coordinator.ObjectStatusActive,
	}

	catalog := &testObjectCatalog{
		record: record,
	}

	nodeClient := &testStorageNodeClient{
		deleteErr: &NodeHTTPError{
			Operation:  "delete",
			StatusCode: 404,
		},
	}

	service, err := NewObjectService(
		&testPlacementManager{},
		&testNodeProvider{node: node},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	err = service.Delete(context.Background(), key)
	if err != nil {
		t.Fatalf("expected delete to succeed for missing node object, got: %v", err)
	}

	if !catalog.markDeletingCalled {
		t.Fatal("expected catalog MarkDeleting to be called")
	}

	if !nodeClient.deleteCall {
		t.Fatal("expected storage node Delete to be called")
	}

	if !catalog.deleteIfMatchCalled {
		t.Fatal("expected catalog DeleteIfMatch to be called")
	}

	if !catalog.deleted {
		t.Fatal("expected catalog record to be deleted")
	}
}

func TestObjectServiceDeleteCatalogCommitFailure(t *testing.T) {
	const key = "documents/report.txt"

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     100,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: "node-1",
		Status: coordinator.ObjectStatusActive,
	}

	commitErr := errors.New("catalog commit failed")

	catalog := &testObjectCatalog{
		record:           record,
		deleteIfMatchErr: commitErr,
	}

	nodeClient := &testStorageNodeClient{}

	service, err := NewObjectService(
		&testPlacementManager{},
		&testNodeProvider{node: node},
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	err = service.Delete(context.Background(), key)
	if !errors.Is(err, commitErr) {
		t.Fatalf("expected catalog commit error, got: %v", err)
	}

	if !catalog.markDeletingCalled {
		t.Fatal("expected catalog MarkDeleting to be called")
	}

	if !nodeClient.deleteCall {
		t.Fatal("expected storage node Delete to be called")
	}

	if !catalog.deleteIfMatchCalled {
		t.Fatal("expected catalog DeleteIfMatch to be called")
	}

	if catalog.record.Status != coordinator.ObjectStatusDeleting {
		t.Fatalf(
			"expected record status deleting, got %q",
			catalog.record.Status,
		)
	}

	if catalog.deleted {
		t.Fatal("catalog record must remain available for recovery")
	}
}
func TestObjectServiceRecoverDeletionsSuccess(t *testing.T) {
	const (
		key1 = "documents/report-1.txt"
		key2 = "documents/report-2.txt"
	)

	node1 := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	node2 := coordinator.Node{
		ID:      "node-2",
		Address: "http://localhost:9002",
		Status:  "online",
	}

	record1 := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key1,
			Size:     100,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: node1.ID,
		Status: coordinator.ObjectStatusDeleting,
	}

	record2 := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key2,
			Size:     200,
			Checksum: strings.Repeat("b", 64),
		},
		NodeID: node2.ID,
		Status: coordinator.ObjectStatusDeleting,
	}

	catalog := &testObjectCatalog{
		records: map[string]ObjectRecord{
			key1: record1,
			key2: record2,
		},
	}

	nodes := &testNodeProvider{
		nodes: map[string]coordinator.Node{
			node1.ID: node1,
			node2.ID: node2,
		},
	}

	nodeClient := &testStorageNodeClient{}

	service, err := NewObjectService(
		&testPlacementManager{},
		nodes,
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	err = service.RecoverDeletions(context.Background())
	if err != nil {
		t.Fatalf("recover deletions: %v", err)
	}

	if !catalog.listDeletingCalled {
		t.Fatal("expected catalog ListDeleting to be called")
	}

	if catalog.markDeletingCalled {
		t.Fatal("Recovery must not call MarkDeleting")
	}

	if !catalog.deleteIfMatchCalled {
		t.Fatal("expected catalog DeleteIfMatch to be called")
	}

	if len(nodeClient.deleteCalls) != 2 {
		t.Fatalf(
			"expected 2 node delete calls, got %d",
			len(nodeClient.deleteCalls),
		)
	}

	deletedKeys := make(map[string]bool)
	for _, key := range nodeClient.deleteCalls {
		deletedKeys[key] = true
	}

	if !deletedKeys[key1] || !deletedKeys[key2] {
		t.Fatalf(
			"expected both objects to be deleted, got %v",
			nodeClient.deleteCalls,
		)
	}

	if len(nodes.calls) != 2 {
		t.Fatalf(
			"expected 2 node lookups, got %d",
			len(nodes.calls),
		)
	}

	resolvedNodes := make(map[string]bool)
	for _, id := range nodes.calls {
		resolvedNodes[id] = true
	}

	if !resolvedNodes[node1.ID] || !resolvedNodes[node2.ID] {
		t.Fatalf("expected both nodes to be resolved, got %v", nodes.calls)
	}

	if len(catalog.records) != 0 {
		t.Fatalf(
			"expected catalog records to be empty, got %d",
			len(catalog.records),
		)
	}
}
func TestObjectServiceRecoverDeletionsNodeNotFound(t *testing.T) {
	const key = "documents/already-deleted.txt"

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     100,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: node.ID,
		Status: coordinator.ObjectStatusDeleting,
	}

	catalog := &testObjectCatalog{
		records: map[string]ObjectRecord{
			key: record,
		},
	}

	nodes := &testNodeProvider{
		nodes: map[string]coordinator.Node{
			node.ID: node,
		},
	}

	nodeClient := &testStorageNodeClient{
		deleteErrByKey: map[string]error{
			key: &NodeHTTPError{
				Operation:  "delete",
				StatusCode: 404,
			},
		},
	}

	service, err := NewObjectService(
		&testPlacementManager{},
		nodes,
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	err = service.RecoverDeletions(context.Background())
	if err != nil {
		t.Fatalf("expected recovery to succeed after node 404, got: %v", err)
	}

	if len(nodeClient.deleteCalls) != 1 ||
		nodeClient.deleteCalls[0] != key {
		t.Fatalf(
			"expected one delete call for %q, got %v",
			key,
			nodeClient.deleteCalls,
		)
	}

	if len(catalog.deleteIfMatchCalls) != 1 ||
		catalog.deleteIfMatchCalls[0] != key {
		t.Fatalf(
			"expected one catalog commit for %q, got %v",
			key,
			catalog.deleteIfMatchCalls,
		)
	}

	if len(catalog.records) != 0 {
		t.Fatalf(
			"expected catalog record to be removed, got %d records",
			len(catalog.records),
		)
	}
}
func TestObjectServiceRecoverDeletionsContinuesAfterNodeFailure(t *testing.T) {
	const (
		failedKey  = "documents/failed.txt"
		successKey = "documents/success.txt"
	)

	node1 := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	node2 := coordinator.Node{
		ID:      "node-2",
		Address: "http://localhost:9002",
		Status:  "online",
	}

	record1 := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      failedKey,
			Size:     100,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: node1.ID,
		Status: coordinator.ObjectStatusDeleting,
	}

	record2 := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      successKey,
			Size:     200,
			Checksum: strings.Repeat("b", 64),
		},
		NodeID: node2.ID,
		Status: coordinator.ObjectStatusDeleting,
	}

	catalog := &testObjectCatalog{
		records: map[string]ObjectRecord{
			failedKey:  record1,
			successKey: record2,
		},
	}

	nodes := &testNodeProvider{
		nodes: map[string]coordinator.Node{
			node1.ID: node1,
			node2.ID: node2,
		},
	}

	nodeClient := &testStorageNodeClient{
		deleteErrByKey: map[string]error{
			failedKey: errors.New("simulated node failure"),
		},
	}

	service, err := NewObjectService(
		&testPlacementManager{},
		nodes,
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	err = service.RecoverDeletions(context.Background())
	if err == nil {
		t.Fatal("expected recovery to report the node failure")
	}

	if len(nodeClient.deleteCalls) != 2 {
		t.Fatalf(
			"expected both node delete calls, got %v",
			nodeClient.deleteCalls,
		)
	}

	if len(catalog.deleteIfMatchCalls) != 1 ||
		catalog.deleteIfMatchCalls[0] != successKey {
		t.Fatalf(
			"expected only successful object to be committed, got %v",
			catalog.deleteIfMatchCalls,
		)
	}

	if _, ok := catalog.records[failedKey]; !ok {
		t.Fatal("expected failed object to remain in catalog")
	}

	if _, ok := catalog.records[successKey]; ok {
		t.Fatal("expected successful object to be removed from catalog")
	}
}
func TestObjectServiceRecoverDeletionsCatalogCommitFailure(t *testing.T) {
	const key = "documents/commit-failure.txt"

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     100,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: node.ID,
		Status: coordinator.ObjectStatusDeleting,
	}

	catalogErr := errors.New("simulated catalog commit failure")

	catalog := &testObjectCatalog{
		records: map[string]ObjectRecord{
			key: record,
		},
		deleteIfMatchErr: catalogErr,
	}

	nodes := &testNodeProvider{
		nodes: map[string]coordinator.Node{
			node.ID: node,
		},
	}

	nodeClient := &testStorageNodeClient{}

	service, err := NewObjectService(
		&testPlacementManager{},
		nodes,
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	err = service.RecoverDeletions(context.Background())
	if !errors.Is(err, catalogErr) {
		t.Fatalf(
			"expected catalog commit error, got: %v",
			err,
		)
	}

	if len(nodeClient.deleteCalls) != 1 ||
		nodeClient.deleteCalls[0] != key {
		t.Fatalf(
			"expected one successful node delete call, got %v",
			nodeClient.deleteCalls,
		)
	}

	if len(catalog.deleteIfMatchCalls) != 1 {
		t.Fatalf(
			"expected one catalog commit attempt, got %v",
			catalog.deleteIfMatchCalls,
		)
	}

	if _, ok := catalog.records[key]; !ok {
		t.Fatal("expected record to remain in catalog after commit failure")
	}
}
func TestObjectServiceRecoverDeletionsContextCanceled(t *testing.T) {
	const key = "documents/canceled.txt"

	node := coordinator.Node{
		ID:      "node-1",
		Address: "http://localhost:19001",
		Status:  "online",
	}

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     100,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: node.ID,
		Status: coordinator.ObjectStatusDeleting,
	}

	catalog := &testObjectCatalog{
		records: map[string]ObjectRecord{
			key: record,
		},
	}

	nodes := &testNodeProvider{
		nodes: map[string]coordinator.Node{
			node.ID: node,
		},
	}

	nodeClient := &testStorageNodeClient{}

	service, err := NewObjectService(
		&testPlacementManager{},
		nodes,
		catalog,
		nodeClient,
	)
	if err != nil {
		t.Fatalf("create object service: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err = service.RecoverDeletions(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf(
			"expected context.Canceled, got: %v",
			err,
		)
	}

	if catalog.listDeletingCalled {
		t.Fatal("expected canceled context to stop before ListDeleting")
	}

	if len(nodes.calls) != 0 {
		t.Fatalf("expected no node lookups, got %v", nodes.calls)
	}

	if len(nodeClient.deleteCalls) != 0 {
		t.Fatalf("expected no node delete calls, got %v", nodeClient.deleteCalls)
	}

	if len(catalog.records) != 1 {
		t.Fatalf(
			"expected catalog record to remain, got %d records",
			len(catalog.records),
		)
	}
}
func TestTestObjectCatalogStoreReturnsErrorWithoutMutatingState(t *testing.T) {
	storeErr := errors.New("catalog store failed")

	existingRecord := ObjectRecord{
		UploadID: "existing-upload",
	}

	catalog := &testObjectCatalog{
		record:   existingRecord,
		stored:   false,
		storeErr: storeErr,
	}

	newRecord := ObjectRecord{
		UploadID: "new-upload",
	}

	err := catalog.Store(context.Background(), "test-key", newRecord)

	if !errors.Is(err, storeErr) {
		t.Fatalf("expected store error %v, got %v", storeErr, err)
	}

	if catalog.record.UploadID != existingRecord.UploadID {
		t.Fatalf("record changed after failed Store: got %q, want %q",
			catalog.record.UploadID, existingRecord.UploadID)
	}

	if catalog.stored {
		t.Fatal("stored must remain false after failed Store")
	}
}
