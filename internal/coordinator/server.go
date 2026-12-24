package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"minigo/internal/internalErrors"
	"minigo/pkg/storage"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

type Node struct {
	ID                 string    `json:"id"`
	Address            string    `json:"address"`
	DataDir            string    `json:"data_dir"`
	TotalBytes         int64     `json:"total_bytes"`
	FreeBytes          int64     `json:"free_bytes"`
	ReservedBytes      int64     `json:"reserved_bytes"`
	CommittedBytes     int64     `json:"committed_bytes"`
	CapacityObservedAt time.Time `json:"capacity_observed_at,omitempty"`
	Status             string    `json:"status"`
	LastHeartbeat      time.Time `json:"last_heartbeat"`
}
type registerRequest struct {
	ID         string    `json:"id"`
	Address    string    `json:"address"`
	DataDir    string    `json:"data_dir"`
	TotalBytes int64     `json:"total_bytes"`
	FreeBytes  int64     `json:"free_bytes"`
	ObservedAt time.Time `json:"observed_at"`
}
type heartbeatRequest struct {
	FreeBytes  int64     `json:"free_bytes"`
	ObservedAt time.Time `json:"observed_at"`
}

// ObjectRecord contains object metadata and its storage location.
type ObjectRecord struct {
	Info     storage.ObjectInfo `json:"object"`
	NodeID   string             `json:"node_id"`
	UploadID string             `json:"upload_id,omitempty"`
	Status   ObjectStatus       `json:"status,omitempty"`
}
type ObjectStatus string

const (
	heartbeatTimeout                  = 30 * time.Second
	ObjectStatusActive   ObjectStatus = "active"
	ObjectStatusDeleting ObjectStatus = "deleting"
)

type objectRecord = ObjectRecord
type Server struct {
	mu                   sync.RWMutex
	nodes                map[string]Node
	reservations         map[string]Reservation
	objects              map[string]objectRecord
	objectIndexPath      string
	reservationIndexPath string
	nodeClient           *http.Client
}

func newServer(
	objects map[string]objectRecord,
	reservations map[string]Reservation,
	objectIndexPath string,
	reservationIndexPath string,
) *Server {
	if objects == nil {
		objects = make(map[string]objectRecord)
	}
	if reservations == nil {
		reservations = make(map[string]Reservation)
	}

	return &Server{
		nodes:                make(map[string]Node),
		reservations:         reservations,
		objects:              objects,
		objectIndexPath:      objectIndexPath,
		reservationIndexPath: reservationIndexPath,
		nodeClient:           defaultNodeHTTPClient,
	}
}
func New() *Server {
	return newServer(nil, nil, "", "")
}
func NewWithObjectIndex(path string) (*Server, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil, errors.New("object index path is required")
	}

	objects, err := loadObjectIndex(path)
	if err != nil {
		return nil, fmt.Errorf("initialize object index: %w", err)
	}
	return newServer(objects, nil, path, ""), nil
}
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if allow, ok := coordinatorAllowedMethods(
		r.URL.Path,
		r.URL.EscapedPath(),
	); ok {
		allowed := false

		for _, method := range strings.Split(allow, ", ") {
			if r.Method == method {
				allowed = true
				break
			}
		}

		if !allowed {
			w.Header().Set("Allow", allow)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
	}
	switch {
	case r.URL.Path == "/health" && r.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]string{
			"service": "minigo-coordinator",
			"status":  "ok",
		})

	case r.URL.Path == "/nodes/register" && r.Method == http.MethodPost:
		s.registerNode(w, r)

	case hasPathSegments(r.URL.Path, "/nodes/", 2, "heartbeat") &&
		r.Method == http.MethodPut:
		s.heartbeat(w, r)

	case r.URL.Path == "/nodes" && r.Method == http.MethodGet:
		s.listNodes(w, r)

	case hasPathSegments(r.URL.Path, "/nodes/", 1, "") &&
		r.Method == http.MethodGet:
		s.getNode(w, r)

	case r.URL.Path == "/placement" && r.Method == http.MethodPost:
		s.handlePlacement(w, r)

	case r.URL.Path == "/reservations" && r.Method == http.MethodPost:
		s.handleReservation(w, r)

	case hasPathSegments(r.URL.Path, "/reservations/", 2, "commit") &&
		r.Method == http.MethodPost:
		s.handleCommitReservation(w, r)

	case hasPathSegments(r.URL.Path, "/reservations/", 1, "") &&
		r.Method == http.MethodDelete:
		s.handleCancelReservation(w, r)

	case r.URL.Path == "/internal/object-deletions" &&
		r.Method == http.MethodGet:
		s.handleListDeletingObjects(w, r)

	case strings.HasPrefix(r.URL.EscapedPath(), "/internal/object-deletions/") &&
		strings.HasSuffix(r.URL.EscapedPath(), "/mark") &&
		r.Method == http.MethodPost:
		s.handleMarkObjectDeleting(w, r)

	case strings.HasPrefix(r.URL.EscapedPath(), "/internal/object-deletions/") &&
		strings.HasSuffix(r.URL.EscapedPath(), "/commit") &&
		r.Method == http.MethodPost:
		s.handleCommitObjectDeletion(w, r)

	case strings.HasPrefix(r.URL.EscapedPath(), "/internal/objects/") &&
		r.Method == http.MethodGet:
		s.handleGetObjectRecord(w, r)

	case strings.HasPrefix(r.URL.EscapedPath(), "/internal/objects/") &&
		r.Method == http.MethodPut:
		s.handlePutObjectRecord(w, r)

	case strings.HasPrefix(r.URL.EscapedPath(), "/internal/objects/") &&
		r.Method == http.MethodDelete:
		s.handleDeleteObjectRecord(w, r)

	case strings.HasPrefix(r.URL.EscapedPath(), "/objects/") &&
		r.Method == http.MethodPut:
		s.handleUpload(w, r)

	case strings.HasPrefix(r.URL.EscapedPath(), "/objects/") &&
		r.Method == http.MethodGet:
		s.handleDownload(w, r)

	default:
		http.NotFound(w, r)
	}
	// if allow, ok := coordinatorAllowedMethods(r.URL.Path, r.URL.EscapedPath()); ok {
	// 	w.Header().Set("Allow", allow)
	// 	http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	// 	return
	// }
}

// hasPathSegments checks an exact route shape below a path prefix.
// If suffix is empty, exactly count segments must follow the prefix.
// Otherwise, the final segment must equal suffix.
func hasPathSegments(path, prefix string, count int, suffix string) bool {
	if !strings.HasPrefix(path, prefix) {
		return false
	}

	remainder := strings.TrimPrefix(path, prefix)
	segments := strings.Split(remainder, "/")

	if len(segments) != count {
		return false
	}

	for _, segment := range segments {
		if segment == "" {
			return false
		}
	}

	if suffix != "" && segments[len(segments)-1] != suffix {
		return false
	}

	return true
}

// coordinatorAllowedMethods returns the allowed methods for a recognized
// Coordinator route. Unknown paths return false and remain 404.
func coordinatorAllowedMethods(path, escapedPath string) (string, bool) {
	switch {
	case path == "/health":
		return http.MethodGet, true

	case path == "/nodes/register":
		return http.MethodPost, true

	case path == "/nodes":
		return http.MethodGet, true

	case path == "/nodes/":
		return "", false

	case hasPathSegments(path, "/nodes/", 2, "heartbeat"):
		return http.MethodPut, true

	case hasPathSegments(path, "/nodes/", 1, ""):
		return http.MethodGet, true

	case path == "/placement":
		return http.MethodPost, true

	case path == "/reservations":
		return http.MethodPost, true

	case hasPathSegments(path, "/reservations/", 2, "commit"):
		return http.MethodPost, true

	case hasPathSegments(path, "/reservations/", 1, ""):
		return http.MethodDelete, true

	case path == "/internal/object-deletions":
		return http.MethodGet, true

	case strings.HasPrefix(escapedPath, "/internal/object-deletions/"):
		remainder := strings.TrimPrefix(
			escapedPath,
			"/internal/object-deletions/",
		)
		if strings.HasSuffix(remainder, "/mark") || strings.HasSuffix(remainder, "/commit") {
			return http.MethodPost, true
		}
		return "", false

	case strings.HasPrefix(escapedPath, "/internal/objects/") &&
		strings.TrimPrefix(escapedPath, "/internal/objects/") != "":
		return "GET, PUT, DELETE", true

	case strings.HasPrefix(escapedPath, "/objects/") &&
		strings.TrimPrefix(escapedPath, "/objects/") != "":
		return "GET, PUT", true

	default:
		return "", false
	}
}
func (s *Server) heartbeat(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/nodes/")
	id := strings.TrimSuffix(path, "/heartbeat")
	id = strings.Trim(id, "/")

	if id == "" || strings.Contains(id, "/") {
		http.Error(w, "invalid node id", http.StatusBadRequest)
		return
	}

	var req heartbeatRequest

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}

	if req.FreeBytes < 0 {
		http.Error(w, "invalid free_bytes", http.StatusBadRequest)
		return
	}

	if req.ObservedAt.IsZero() {
		http.Error(w, "observed_at is required", http.StatusBadRequest)
		return
	}

	now := time.Now().UTC()
	observedAt := req.ObservedAt.UTC()

	if observedAt.After(now.Add(time.Minute)) {
		http.Error(w, "observed_at is in the future", http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	node, exists := s.nodes[id]
	if !exists {
		http.Error(w, "node not found", http.StatusNotFound)
		return
	}

	if req.FreeBytes > node.TotalBytes {
		http.Error(w, "free_bytes exceeds total_bytes", http.StatusBadRequest)
		return
	}

	if !node.CapacityObservedAt.IsZero() &&
		observedAt.Before(node.CapacityObservedAt) {
		http.Error(w, "stale capacity observation", http.StatusConflict)
		return
	}

	node.FreeBytes = req.FreeBytes
	node.CapacityObservedAt = observedAt
	node.Status = "online"
	node.LastHeartbeat = now

	nextReservations := cloneReservations(s.reservations)
	reconciliationChanged := false
	var reconciledBytes int64

	for reservationID, reservation := range nextReservations {
		if reservation.Status != ReservationCommitted {
			continue
		}

		if reservation.CommittedAt == nil ||
			reservation.CommittedAt.After(observedAt) {
			continue
		}

		if !containsNodeID(reservation.NodeIDs, id) {
			continue
		}

		if containsNodeID(reservation.ReconciledNodeIDs, id) {
			continue
		}
		maxInt64 := int64(^uint64(0) >> 1)

		if reservation.RequiredBytes > maxInt64-reconciledBytes {
			http.Error(
				w,
				"reconciled capacity overflow",
				http.StatusInternalServerError,
			)
			return
		}
		reservation.ReconciledNodeIDs = append(
			reservation.ReconciledNodeIDs,
			id,
		)

		nextReservations[reservationID] = reservation
		reconciliationChanged = true
		reconciledBytes += reservation.RequiredBytes
	}

	if reconciliationChanged {
		if node.CommittedBytes < 0 || reconciledBytes > node.CommittedBytes {
			http.Error(
				w,
				"committed capacity underflow",
				http.StatusInternalServerError,
			)
			return
		}
		if err := s.persistReservationsLocked(nextReservations); err != nil {
			http.Error(
				w,
				"failed to persist reservation reconciliation",
				http.StatusInternalServerError,
			)
			return
		}

		node.CommittedBytes -= reconciledBytes
		if node.CommittedBytes < 0 {
			node.CommittedBytes = 0
		}
	}

	s.nodes[id] = node

	writeJSON(w, http.StatusOK, node)
}
func (s *Server) listNodes(w http.ResponseWriter, _ *http.Request) {
	s.mu.RLock()

	nodes := make([]Node, 0, len(s.nodes))
	for _, node := range s.nodes {
		nodes = append(nodes, node)
	}

	s.mu.RUnlock()

	writeJSON(w, http.StatusOK, map[string]any{
		"count": len(nodes),
		"nodes": nodes,
	})
}
func (s *Server) getNode(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/nodes/")
	id = strings.TrimSpace(id)

	if id == "" || strings.Contains(id, "/") {
		http.Error(w, "invalid node id", http.StatusBadRequest)
		return
	}

	node, err := s.GetNode(id)
	if err != nil {
		if errors.Is(err, ErrNodeNotFound) {
			http.Error(w, "node not found", http.StatusNotFound)
			return
		}

		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, node)
}
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	_ = json.NewEncoder(w).Encode(value)
}
func (s *Server) Run(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Second
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			s.updateNodeStatuses(now.UTC())
		}
	}
}
func (s *Server) updateNodeStatuses(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for id, node := range s.nodes {
		if now.Sub(node.LastHeartbeat) > heartbeatTimeout {
			node.Status = "offline"
			s.nodes[id] = node
		}
	}
}
func (s *Server) GetNode(id string) (Node, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	node, exists := s.nodes[id]
	if !exists {
		return Node{}, ErrNodeNotFound
	}

	return node, nil
}
func objectKeyFromRequest(r *http.Request, prefix string) (string, error) {
	escapedPath := r.URL.EscapedPath()

	if !strings.HasPrefix(escapedPath, prefix) {
		return "", storage.ErrInvalidKey
	}

	escapedKey := strings.TrimPrefix(escapedPath, prefix)

	key, err := url.PathUnescape(escapedKey)
	if err != nil {
		return "", storage.ErrInvalidKey
	}

	if err := storage.ValidateKey(key); err != nil {
		return "", err
	}

	return key, nil
}
func (s *Server) handleGetObjectRecord(
	w http.ResponseWriter,
	r *http.Request,
) {
	key, err := objectKeyFromRequest(r, "/internal/objects/")
	if err != nil {
		http.Error(w, "invalid object key", http.StatusBadRequest)
		return
	}

	record, err := s.Get(key)
	if err != nil {
		if errors.Is(err, internalErrors.ErrObjectRecordNotFound) {
			http.Error(w, "object record not found", http.StatusNotFound)
			return
		}

		if errors.Is(err, internalErrors.ErrObjectRecordInvalid) {
			http.Error(w, "invalid object record", http.StatusBadRequest)
			return
		}

		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, record)
}
func (s *Server) handlePutObjectRecord(
	w http.ResponseWriter,
	r *http.Request,
) {
	key, err := objectKeyFromRequest(r, "/internal/objects/")
	if err != nil {
		http.Error(w, "invalid object key", http.StatusBadRequest)
		return
	}

	const maxRecordBytes = 1 << 20

	r.Body = http.MaxBytesReader(w, r.Body, maxRecordBytes)

	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	var record ObjectRecord

	if err := decoder.Decode(&record); err != nil {
		http.Error(w, "invalid object record", http.StatusBadRequest)
		return
	}

	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		http.Error(w, "request must contain one JSON object", http.StatusBadRequest)
		return
	}

	if record.Info.Key != key {
		http.Error(w, "object key mismatch", http.StatusBadRequest)
		return
	}

	ifNoneMatch := r.Header.Get("If-None-Match")

	if ifNoneMatch != "" && ifNoneMatch != "*" {
		http.Error(w, "invalid If-None-Match header", http.StatusBadRequest)
		return
	}

	if ifNoneMatch == "*" {
		err = s.StoreIfAbsent(key, record)

		if errors.Is(err, internalErrors.ErrObjectRecordAlreadyExists) {
			http.Error(w, "object record already exists", http.StatusConflict)
			return
		}
	} else {
		err = s.Store(key, record)
	}

	if err != nil {
		if errors.Is(err, internalErrors.ErrObjectRecordConflict) {
			http.Error(w, "object record conflict", http.StatusConflict)
			return
		}
		if errors.Is(err, internalErrors.ErrObjectRecordInvalid) {
			http.Error(w, "invalid object record", http.StatusBadRequest)
			return
		}

		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	if ifNoneMatch == "*" {
		w.WriteHeader(http.StatusCreated)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}
func (s *Server) handleDeleteObjectRecord(
	w http.ResponseWriter,
	r *http.Request,
) {
	key, err := objectKeyFromRequest(r, "/internal/objects/")
	if err != nil {
		http.Error(w, "invalid object key", http.StatusBadRequest)
		return
	}

	err = s.Delete(key)
	if err != nil {
		if errors.Is(err, internalErrors.ErrObjectRecordNotFound) {
			http.Error(w, "object record not found", http.StatusNotFound)
			return
		}

		if errors.Is(err, internalErrors.ErrObjectRecordInvalid) {
			http.Error(w, "invalid object key", http.StatusBadRequest)
			return
		}

		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}
func objectDeletionKeyFromRequest(
	r *http.Request,
	suffix string,
) (string, error) {
	const prefix = "/internal/object-deletions/"

	if suffix != "mark" && suffix != "commit" {
		return "", storage.ErrInvalidKey
	}

	escapedPath := r.URL.EscapedPath()

	if !strings.HasPrefix(escapedPath, prefix) {
		return "", storage.ErrInvalidKey
	}

	escapedRemainder := strings.TrimPrefix(escapedPath, prefix)
	escapedSuffix := "/" + suffix

	if !strings.HasSuffix(escapedRemainder, escapedSuffix) {
		return "", storage.ErrInvalidKey
	}

	escapedKey := strings.TrimSuffix(escapedRemainder, escapedSuffix)

	if escapedKey == "" {
		return "", storage.ErrInvalidKey
	}

	key, err := url.PathUnescape(escapedKey)
	if err != nil {
		return "", storage.ErrInvalidKey
	}

	if err := storage.ValidateKey(key); err != nil {
		return "", err
	}

	return key, nil
}
func decodeExpectedObjectRecord(
	w http.ResponseWriter,
	r *http.Request,
	key string,
) (ObjectRecord, bool) {
	const maxRecordBytes = 1 << 20

	r.Body = http.MaxBytesReader(w, r.Body, maxRecordBytes)

	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	var expected ObjectRecord

	if err := decoder.Decode(&expected); err != nil {
		http.Error(w, "invalid object record", http.StatusBadRequest)
		return ObjectRecord{}, false
	}

	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		http.Error(
			w,
			"request must contain one JSON object",
			http.StatusBadRequest,
		)
		return ObjectRecord{}, false
	}

	if expected.Info.Key != key {
		http.Error(w, "object key mismatch", http.StatusBadRequest)
		return ObjectRecord{}, false
	}

	return expected, true
}
func (s *Server) handleMarkObjectDeleting(
	w http.ResponseWriter,
	r *http.Request,
) {
	key, err := objectDeletionKeyFromRequest(r, "mark")
	if err != nil {
		http.Error(w, "invalid object key", http.StatusBadRequest)
		return
	}

	expected, ok := decodeExpectedObjectRecord(w, r, key)
	if !ok {
		return
	}

	err = s.MarkDeleting(key, expected)
	if err != nil {
		switch {
		case errors.Is(err, internalErrors.ErrObjectRecordNotFound):
			http.Error(w, "object record not found", http.StatusNotFound)

		case errors.Is(err, internalErrors.ErrObjectRecordConflict):
			http.Error(w, "object record conflict", http.StatusConflict)

		case errors.Is(err, internalErrors.ErrObjectRecordInvalid):
			http.Error(w, "invalid object record", http.StatusBadRequest)

		default:
			http.Error(w, "internal server error", http.StatusInternalServerError)
		}
		return
	}

	w.WriteHeader(http.StatusNoContent)
}
func (s *Server) handleCommitObjectDeletion(
	w http.ResponseWriter,
	r *http.Request,
) {
	key, err := objectDeletionKeyFromRequest(r, "commit")
	if err != nil {
		http.Error(w, "invalid object key", http.StatusBadRequest)
		return
	}

	expected, ok := decodeExpectedObjectRecord(w, r, key)
	if !ok {
		return
	}

	err = s.DeleteIfMatch(key, expected)
	if err != nil {
		switch {
		case errors.Is(err, internalErrors.ErrObjectRecordNotFound):
			http.Error(w, "object record not found", http.StatusNotFound)

		case errors.Is(err, internalErrors.ErrObjectRecordConflict):
			http.Error(w, "object record conflict", http.StatusConflict)

		case errors.Is(err, internalErrors.ErrObjectRecordInvalid):
			http.Error(w, "invalid object record", http.StatusBadRequest)

		default:
			http.Error(w, "internal server error", http.StatusInternalServerError)
		}
		return
	}

	w.WriteHeader(http.StatusNoContent)
}
func (s *Server) handleListDeletingObjects(
	w http.ResponseWriter,
	_ *http.Request,
) {
	records, err := s.ListDeleting()
	if err != nil {
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, records)
}
func NewWithIndexes(
	objectIndexPath string,
	reservationIndexPath string,
) (*Server, error) {
	objectIndexPath = strings.TrimSpace(objectIndexPath)
	reservationIndexPath = strings.TrimSpace(reservationIndexPath)

	if objectIndexPath == "" {
		return nil, errors.New("object index path is required")
	}

	if reservationIndexPath == "" {
		return nil, errors.New("reservation index path is required")
	}

	objects, err := loadObjectIndex(objectIndexPath)
	if err != nil {
		return nil, fmt.Errorf("initialize object index: %w", err)
	}

	reservations, err := loadReservationIndex(reservationIndexPath)
	if err != nil {
		return nil, fmt.Errorf("initialize reservation index: %w", err)
	}

	return newServer(
		objects,
		reservations,
		objectIndexPath,
		reservationIndexPath,
	), nil
}

func (s *Server) registerNode(w http.ResponseWriter, r *http.Request) {
	var req registerRequest

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}

	req.ID = strings.TrimSpace(req.ID)
	req.Address = strings.TrimSpace(req.Address)
	req.DataDir = strings.TrimSpace(req.DataDir)

	if req.ID == "" || req.Address == "" || req.DataDir == "" {
		http.Error(w, "id, address and data_dir are required", http.StatusBadRequest)
		return
	}

	if req.TotalBytes < 0 || req.FreeBytes < 0 || req.FreeBytes > req.TotalBytes {
		http.Error(w, "invalid storage capacity", http.StatusBadRequest)
		return
	}

	if req.ObservedAt.IsZero() {
		http.Error(w, "observed_at is required", http.StatusBadRequest)
		return
	}

	now := time.Now().UTC()
	observedAt := req.ObservedAt.UTC()

	if observedAt.After(now.Add(time.Minute)) {
		http.Error(w, "observed_at is in the future", http.StatusBadRequest)
		return
	}

	node := Node{
		ID:                 req.ID,
		Address:            req.Address,
		DataDir:            req.DataDir,
		TotalBytes:         req.TotalBytes,
		FreeBytes:          req.FreeBytes,
		CapacityObservedAt: observedAt,
		Status:             "online",
		LastHeartbeat:      now,
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// Preserve accounting when a node re-registers
	// during the same coordinator lifetime.
	if existing, exists := s.nodes[node.ID]; exists {
		if !existing.CapacityObservedAt.IsZero() &&
			observedAt.Before(existing.CapacityObservedAt) {
			http.Error(w, "stale capacity observation", http.StatusConflict)
			return
		}
		node.ReservedBytes = existing.ReservedBytes
		node.CommittedBytes = existing.CommittedBytes
		node.CapacityObservedAt = existing.CapacityObservedAt

		s.nodes[node.ID] = node
		writeJSON(w, http.StatusCreated, node)
		return
	}

	// Rebuild accounting for a node registering after coordinator restart.
	nextReservations := cloneReservations(s.reservations)

	var reservedBytes int64
	var committedBytes int64
	reservationsChanged := false

	for reservationID, reservation := range nextReservations {
		if !containsNodeID(reservation.NodeIDs, node.ID) {
			continue
		}

		if reservation.Status == ReservationPending {
			if !now.Before(reservation.ExpiresAt) {
				reservation.Status = ReservationExpired
				nextReservations[reservationID] = reservation
				reservationsChanged = true
				continue
			}
			if reservation.RequiredBytes > int64(^uint64(0)>>1)-reservedBytes {
				http.Error(w, "reserved capacity overflow", http.StatusInternalServerError)
				return
			}
			reservedBytes += reservation.RequiredBytes
			continue
		}

		if reservation.Status != ReservationCommitted {
			continue
		}

		if reservation.CommittedAt == nil {
			continue
		}

		if reservation.CommittedAt.After(observedAt) {
			if !containsNodeID(reservation.ReconciledNodeIDs, node.ID) {
				if reservation.RequiredBytes > int64(^uint64(0)>>1)-committedBytes {
					http.Error(w, "committed capacity overflow", http.StatusInternalServerError)
					return
				}
				committedBytes += reservation.RequiredBytes
			}
			continue
		}

		if !containsNodeID(reservation.ReconciledNodeIDs, node.ID) {
			reservation.ReconciledNodeIDs = append(
				reservation.ReconciledNodeIDs,
				node.ID,
			)

			nextReservations[reservationID] = reservation
			reservationsChanged = true
		}
	}

	node.ReservedBytes = reservedBytes
	node.CommittedBytes = committedBytes

	// Persist all expiration and reconciliation changes before
	// making the node visible to the coordinator.
	if reservationsChanged {
		if err := s.persistReservationsLocked(nextReservations); err != nil {
			http.Error(
				w,
				"failed to persist reservation recovery",
				http.StatusInternalServerError,
			)
			return
		}
	}

	s.nodes[node.ID] = node

	writeJSON(w, http.StatusCreated, node)
}
