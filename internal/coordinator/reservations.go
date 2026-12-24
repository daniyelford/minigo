package coordinator

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

type ReservationStatus string

const (
	defaultReservationTTL                   = 2 * time.Minute
	ReservationPending    ReservationStatus = "pending"
	ReservationCommitted  ReservationStatus = "committed"
	ReservationCancelled  ReservationStatus = "cancelled"
	ReservationExpired    ReservationStatus = "expired"
)

var (
	ErrReservationNotFound         = errors.New("reservation not found")
	ErrReservationNotPending       = errors.New("reservation is not pending")
	ErrReservationAlreadyCommitted = errors.New("reservation already committed")
)

type Reservation struct {
	ID                string            `json:"id"`
	ObjectKey         string            `json:"object_key"`
	RequiredBytes     int64             `json:"required_bytes"`
	Replicas          int               `json:"replicas"`
	NodeIDs           []string          `json:"node_ids"`
	Status            ReservationStatus `json:"status"`
	CreatedAt         time.Time         `json:"created_at"`
	ExpiresAt         time.Time         `json:"expires_at"`
	CommittedAt       *time.Time        `json:"committed_at,omitempty"`
	ReconciledNodeIDs []string          `json:"reconciled_node_ids,omitempty"`
}

type reservationRequest struct {
	ObjectKey     string `json:"object_key"`
	RequiredBytes int64  `json:"required_bytes"`
	Replicas      int    `json:"replicas"`
}

type reservationResponse struct {
	Reservation Reservation     `json:"reservation"`
	Nodes       []placementNode `json:"nodes"`
}

func generateReservationID() (string, error) {
	var id [16]byte

	if _, err := rand.Read(id[:]); err != nil {
		return "", err
	}

	return hex.EncodeToString(id[:]), nil
}
func containsNodeID(nodeIDs []string, target string) bool {
	for _, id := range nodeIDs {
		if id == target {
			return true
		}
	}

	return false
}
func cloneReservations(
	source map[string]Reservation,
) map[string]Reservation {
	cloned := make(map[string]Reservation, len(source))

	for id, reservation := range source {
		reservation.NodeIDs = append(
			[]string(nil),
			reservation.NodeIDs...,
		)

		reservation.ReconciledNodeIDs = append(
			[]string(nil),
			reservation.ReconciledNodeIDs...,
		)

		if reservation.CommittedAt != nil {
			committedAt := *reservation.CommittedAt
			reservation.CommittedAt = &committedAt
		}

		cloned[id] = reservation
	}

	return cloned
}
func (s *Server) persistReservationsLocked(
	next map[string]Reservation,
) error {
	if s.reservationIndexPath != "" {
		if err := saveReservationIndex(
			s.reservationIndexPath,
			next,
		); err != nil {
			return err
		}
	}

	s.reservations = next

	return nil
}

// Reserve selects nodes and reserves their capacity atomically.
func (s *Server) Reserve(
	objectKey string,
	requiredBytes int64,
	replicas int,
) (Reservation, []Node, error) {
	if objectKey == "" || requiredBytes < 0 || replicas < 1 {
		return Reservation{}, nil, ErrInvalidPlacementRequest
	}
	id, err := generateReservationID()
	if err != nil {
		return Reservation{}, nil, err
	}
	now := time.Now().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.releaseExpiredReservationsLocked(now); err != nil {
		return Reservation{}, nil, err
	}
	selected, err := s.selectNodesLocked(
		objectKey,
		requiredBytes,
		replicas,
	)
	if err != nil {
		return Reservation{}, nil, err
	}

	reservation := Reservation{
		ID:            id,
		ObjectKey:     objectKey,
		RequiredBytes: requiredBytes,
		Replicas:      replicas,
		NodeIDs:       make([]string, 0, len(selected)),
		CreatedAt:     now,
		ExpiresAt:     now.Add(defaultReservationTTL),
		Status:        ReservationPending,
	}
	// First, collect the selected node IDs.
	for _, selectedNode := range selected {
		reservation.NodeIDs = append(
			reservation.NodeIDs,
			selectedNode.ID,
		)
	}

	// Persist the reservation before changing node capacity.
	next := cloneReservations(s.reservations)
	next[reservation.ID] = reservation

	if err := s.persistReservationsLocked(next); err != nil {
		return Reservation{}, nil, err
	}

	// Only update capacity after persistence succeeds.
	for _, selectedNode := range selected {
		node := s.nodes[selectedNode.ID]

		node.ReservedBytes += requiredBytes
		s.nodes[node.ID] = node
	}
	return reservation, selected, nil
}
func (s *Server) releaseExpiredReservationsLocked(now time.Time) error {
	next := make(map[string]Reservation, len(s.reservations))
	var expiredReservations []Reservation

	// ابتدا رزروهای منقضی‌شده را شناسایی می‌کنیم.
	for id, reservation := range s.reservations {
		next[id] = reservation

		if reservation.Status != ReservationPending ||
			now.Before(reservation.ExpiresAt) {
			continue
		}

		reservation.Status = ReservationExpired
		next[id] = reservation

		expiredReservations = append(
			expiredReservations,
			reservation,
		)
	}

	if len(expiredReservations) == 0 {
		return nil
	}

	// قبل از ذخیره‌سازی، ظرفیت تمام Nodeهای درگیر را بررسی می‌کنیم.
	releaseBytes := make(map[string]int64)

	for _, reservation := range expiredReservations {
		if reservation.RequiredBytes < 0 {
			return errors.New("invalid reservation capacity")
		}

		for _, nodeID := range reservation.NodeIDs {
			node, exists := s.nodes[nodeID]
			if !exists {
				continue
			}

			if node.ReservedBytes < 0 {
				return errors.New("node reserved capacity is inconsistent")
			}

			currentRelease := releaseBytes[nodeID]

			if currentRelease > node.ReservedBytes ||
				reservation.RequiredBytes > node.ReservedBytes-currentRelease {
				return errors.New("node reserved capacity underflow")
			}

			releaseBytes[nodeID] = currentRelease + reservation.RequiredBytes
		}
	}

	// فقط بعد از موفقیت بررسی ظرفیت، وضعیت رزروها را پایدار می‌کنیم.
	if err := s.persistReservationsLocked(next); err != nil {
		return err
	}

	// پس از ذخیره موفق، ظرفیت Nodeها را به‌روزرسانی می‌کنیم.
	for nodeID, bytes := range releaseBytes {
		node := s.nodes[nodeID]
		node.ReservedBytes -= bytes
		s.nodes[nodeID] = node
	}

	return nil
}
func (s *Server) handleReservation(
	w http.ResponseWriter,
	r *http.Request,
) {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)

	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	var req reservationRequest

	if err := decoder.Decode(&req); err != nil {
		http.Error(w, "invalid JSON request", http.StatusBadRequest)
		return
	}

	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		http.Error(
			w,
			"request must contain one JSON object",
			http.StatusBadRequest,
		)
		return
	}

	reservation, selected, err := s.Reserve(
		req.ObjectKey,
		req.RequiredBytes,
		req.Replicas,
	)

	if err != nil {
		if errors.Is(err, ErrInvalidPlacementRequest) {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		if errors.Is(err, ErrInsufficientNodes) {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}

		http.Error(w, "reservation failed", http.StatusInternalServerError)
		return
	}

	result := reservationResponse{
		Reservation: reservation,
		Nodes:       make([]placementNode, 0, len(selected)),
	}

	for _, node := range selected {
		result.Nodes = append(result.Nodes, placementNode{
			ID:        node.ID,
			Address:   node.Address,
			FreeBytes: node.FreeBytes,
		})
	}

	writeJSON(w, http.StatusCreated, result)
}
func (s *Server) CancelReservation(id string) error {
	if id == "" {
		return ErrReservationNotFound
	}

	now := time.Now().UTC()

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.releaseExpiredReservationsLocked(now); err != nil {
		return err
	}

	reservation, exists := s.reservations[id]
	if !exists {
		return ErrReservationNotFound
	}

	if reservation.Status != ReservationPending {
		return ErrReservationNotPending
	}

	if reservation.RequiredBytes < 0 {
		return errors.New("invalid reservation capacity")
	}

	// ابتدا ظرفیت تمام Nodeهای درگیر را بررسی می‌کنیم.
	releaseBytes := make(map[string]int64)

	for _, nodeID := range reservation.NodeIDs {
		node, exists := s.nodes[nodeID]
		if !exists {
			continue
		}

		if node.ReservedBytes < 0 {
			return errors.New("node reserved capacity is inconsistent")
		}

		currentRelease := releaseBytes[nodeID]

		if currentRelease > node.ReservedBytes ||
			reservation.RequiredBytes > node.ReservedBytes-currentRelease {
			return errors.New("node reserved capacity underflow")
		}

		releaseBytes[nodeID] = currentRelease + reservation.RequiredBytes
	}

	// فقط پس از اعتبارسنجی، وضعیت رزرو را ذخیره می‌کنیم.
	reservation.Status = ReservationCancelled

	next := cloneReservations(s.reservations)
	next[id] = reservation

	if err := s.persistReservationsLocked(next); err != nil {
		return err
	}

	// پس از ذخیره موفق، ظرفیت Nodeها آزاد می‌شود.
	for nodeID, bytes := range releaseBytes {
		node := s.nodes[nodeID]
		node.ReservedBytes -= bytes
		s.nodes[nodeID] = node
	}

	return nil
}
func (s *Server) handleCancelReservation(
	w http.ResponseWriter,
	r *http.Request,
) {
	id := strings.TrimPrefix(r.URL.Path, "/reservations/")
	id = strings.TrimSuffix(id, "/")

	if id == "" || strings.Contains(id, "/") || id == "commit" {
		http.Error(w, "invalid reservation ID", http.StatusBadRequest)
		return
	}

	err := s.CancelReservation(id)

	switch {
	case errors.Is(err, ErrReservationNotFound):
		http.Error(w, err.Error(), http.StatusNotFound)
		return

	case errors.Is(err, ErrReservationNotPending):
		http.Error(w, err.Error(), http.StatusConflict)
		return

	case err != nil:
		http.Error(w, "reservation cancellation failed", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) CommitReservation(id string) (Reservation, error) {
	if id == "" {
		return Reservation{}, ErrReservationNotFound
	}

	now := time.Now().UTC()

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.releaseExpiredReservationsLocked(now); err != nil {
		return Reservation{}, err
	}

	reservation, exists := s.reservations[id]
	if !exists {
		return Reservation{}, ErrReservationNotFound
	}

	// Repeated commit requests are safe.
	if reservation.Status == ReservationCommitted {
		return reservation, nil
	}

	if reservation.Status != ReservationPending {
		return Reservation{}, ErrReservationNotPending
	}

	for _, nodeID := range reservation.NodeIDs {
		node, exists := s.nodes[nodeID]
		if !exists {
			return Reservation{}, ErrReservationNotFound
		}

		if node.ReservedBytes < reservation.RequiredBytes {
			return Reservation{}, errors.New("node reserved capacity is inconsistent")
		}
		if node.ReservedBytes < 0 ||
			node.CommittedBytes < 0 ||
			node.FreeBytes < 0 ||
			node.ReservedBytes > node.FreeBytes ||
			node.CommittedBytes > node.FreeBytes-node.ReservedBytes {
			return Reservation{}, errors.New("node capacity accounting is inconsistent")
		}

		if reservation.RequiredBytes > node.FreeBytes-node.CommittedBytes {
			return Reservation{}, errors.New("node committed capacity would overflow")
		}
	}

	reservation.Status = ReservationCommitted
	reservation.CommittedAt = &now

	next := cloneReservations(s.reservations)
	next[id] = reservation

	if err := s.persistReservationsLocked(next); err != nil {
		return Reservation{}, err
	}

	// Update capacity only after commit is persisted.
	for _, nodeID := range reservation.NodeIDs {
		node := s.nodes[nodeID]

		node.ReservedBytes -= reservation.RequiredBytes
		node.CommittedBytes += reservation.RequiredBytes

		s.nodes[nodeID] = node
	}

	return reservation, nil
}

func (s *Server) handleCommitReservation(
	w http.ResponseWriter,
	r *http.Request,
) {
	id := strings.TrimPrefix(r.URL.Path, "/reservations/")
	id = strings.TrimSuffix(id, "/commit")

	if id == "" || strings.Contains(id, "/") {
		http.Error(w, "invalid reservation ID", http.StatusBadRequest)
		return
	}

	reservation, err := s.CommitReservation(id)

	switch {
	case errors.Is(err, ErrReservationNotFound):
		http.Error(w, err.Error(), http.StatusNotFound)
		return

	case errors.Is(err, ErrReservationNotPending):
		http.Error(w, err.Error(), http.StatusConflict)
		return

	case err != nil:
		http.Error(w, "reservation commit failed", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, reservation)
}
