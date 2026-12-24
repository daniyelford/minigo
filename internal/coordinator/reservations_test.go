package coordinator

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newReservationTestServer(freeBytes int64) *Server {
	s := New()

	s.nodes["node-1"] = Node{
		ID:            "node-1",
		Address:       "http://localhost:19001",
		DataDir:       "./data-node-1",
		TotalBytes:    freeBytes,
		FreeBytes:     freeBytes,
		ReservedBytes: 0,
		Status:        "online",
		LastHeartbeat: time.Now().UTC(),
	}

	return s
}

func TestReserveCapacity(t *testing.T) {
	s := newReservationTestServer(1000)

	reservation, nodes, err := s.Reserve("file-a.txt", 400, 1)
	if err != nil {
		t.Fatalf("Reserve() error = %v", err)
	}

	if reservation.ID == "" {
		t.Fatal("reservation ID is empty")
	}

	if len(nodes) != 1 {
		t.Fatalf("selected nodes = %d, want 1", len(nodes))
	}

	node := s.nodes["node-1"]

	if node.ReservedBytes != 400 {
		t.Fatalf("ReservedBytes = %d, want 400", node.ReservedBytes)
	}
}

func TestReservePreventsOverAllocation(t *testing.T) {
	s := newReservationTestServer(1000)

	_, _, err := s.Reserve("file-a.txt", 700, 1)
	if err != nil {
		t.Fatalf("first Reserve() error = %v", err)
	}

	_, _, err = s.Reserve("file-b.txt", 400, 1)

	if !errors.Is(err, ErrInsufficientNodes) {
		t.Fatalf("second Reserve() error = %v, want ErrInsufficientNodes", err)
	}

	node := s.nodes["node-1"]

	if node.ReservedBytes != 700 {
		t.Fatalf("ReservedBytes = %d, want 700", node.ReservedBytes)
	}
}

func TestReserveConcurrency(t *testing.T) {
	const (
		capacity        = int64(1000)
		requestBytes    = int64(100)
		requestCount    = 20
		expectedSuccess = 10
	)

	s := newReservationTestServer(capacity)

	var successes atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < requestCount; i++ {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			_, _, err := s.Reserve(
				"concurrent-file-"+string(rune('A'+i)),
				requestBytes,
				1,
			)

			if err == nil {
				successes.Add(1)
			}
		}(i)
	}

	wg.Wait()

	if got := int(successes.Load()); got != expectedSuccess {
		t.Fatalf("successful reservations = %d, want %d", got, expectedSuccess)
	}

	node := s.nodes["node-1"]

	if node.ReservedBytes != capacity {
		t.Fatalf(
			"ReservedBytes = %d, want %d",
			node.ReservedBytes,
			capacity,
		)
	}
}

func TestExpiredReservationReleasesCapacity(t *testing.T) {
	s := newReservationTestServer(1000)

	reservation, _, err := s.Reserve("file-a.txt", 600, 1)
	if err != nil {
		t.Fatalf("Reserve() error = %v", err)
	}

	s.mu.Lock()

	expired := s.reservations[reservation.ID]
	expired.ExpiresAt = time.Now().UTC().Add(-time.Second)
	s.reservations[reservation.ID] = expired

	s.mu.Unlock()

	_, err = s.SelectNodes("file-b.txt", 500, 1)
	if err != nil {
		t.Fatalf("SelectNodes() after expiration error = %v", err)
	}

	node := s.nodes["node-1"]

	if node.ReservedBytes != 0 {
		t.Fatalf("ReservedBytes = %d, want 0", node.ReservedBytes)
	}

	expiredReservation, ok := s.reservations[reservation.ID]
	if !ok {
		t.Fatal("expired reservation was removed; want it to remain in history")
	}

	if expiredReservation.Status != ReservationExpired {
		t.Fatalf(
			"reservation status = %q, want %q",
			expiredReservation.Status,
			ReservationExpired,
		)
	}
}

func TestPlacementRespectsReservedCapacity(t *testing.T) {
	s := newReservationTestServer(1000)

	_, _, err := s.Reserve("file-a.txt", 700, 1)
	if err != nil {
		t.Fatalf("Reserve() error = %v", err)
	}

	_, err = s.SelectNodes("file-b.txt", 400, 1)

	if !errors.Is(err, ErrInsufficientNodes) {
		t.Fatalf("SelectNodes() error = %v, want ErrInsufficientNodes", err)
	}
}

func TestCancelReservationReleasesCapacity(t *testing.T) {
	s := newReservationTestServer(1000)

	reservation, _, err := s.Reserve("file-a.txt", 600, 1)
	if err != nil {
		t.Fatalf("Reserve() error = %v", err)
	}

	if err := s.CancelReservation(reservation.ID); err != nil {
		t.Fatalf("CancelReservation() error = %v", err)
	}

	node := s.nodes["node-1"]

	if node.ReservedBytes != 0 {
		t.Fatalf("ReservedBytes = %d, want 0", node.ReservedBytes)
	}

	cancelled := s.reservations[reservation.ID]

	if cancelled.Status != ReservationCancelled {
		t.Fatalf("Status = %q, want %q", cancelled.Status, ReservationCancelled)
	}
}

func TestCancelReservationTwice(t *testing.T) {
	s := newReservationTestServer(1000)

	reservation, _, err := s.Reserve("file-a.txt", 600, 1)
	if err != nil {
		t.Fatalf("Reserve() error = %v", err)
	}

	if err := s.CancelReservation(reservation.ID); err != nil {
		t.Fatalf("first CancelReservation() error = %v", err)
	}

	err = s.CancelReservation(reservation.ID)

	if !errors.Is(err, ErrReservationNotPending) {
		t.Fatalf("second CancelReservation() error = %v, want ErrReservationNotPending", err)
	}

	if got := s.nodes["node-1"].ReservedBytes; got != 0 {
		t.Fatalf("ReservedBytes = %d, want 0", got)
	}
}

func TestCancelCommittedReservation(t *testing.T) {
	s := newReservationTestServer(1000)

	reservation, _, err := s.Reserve("file-a.txt", 600, 1)
	if err != nil {
		t.Fatalf("Reserve() error = %v", err)
	}

	s.mu.Lock()
	current := s.reservations[reservation.ID]
	current.Status = ReservationCommitted
	s.reservations[reservation.ID] = current
	s.mu.Unlock()

	err = s.CancelReservation(reservation.ID)

	if !errors.Is(err, ErrReservationNotPending) {
		t.Fatalf("CancelReservation() error = %v, want ErrReservationNotPending", err)
	}

	if got := s.nodes["node-1"].ReservedBytes; got != 600 {
		t.Fatalf("ReservedBytes = %d, want 600", got)
	}
}

func TestCancelReservationNotFound(t *testing.T) {
	s := New()

	err := s.CancelReservation("unknown")

	if !errors.Is(err, ErrReservationNotFound) {
		t.Fatalf("CancelReservation() error = %v, want ErrReservationNotFound", err)
	}
}

func TestCommitReservationMovesCapacity(t *testing.T) {
	s := newReservationTestServer(1000)

	reservation, _, err := s.Reserve("file-a.txt", 600, 1)
	if err != nil {
		t.Fatalf("Reserve() error = %v", err)
	}

	committed, err := s.CommitReservation(reservation.ID)
	if err != nil {
		t.Fatalf("CommitReservation() error = %v", err)
	}

	if committed.Status != ReservationCommitted {
		t.Fatalf("Status = %q, want %q", committed.Status, ReservationCommitted)
	}

	if committed.CommittedAt == nil {
		t.Fatal("CommittedAt is nil")
	}

	node := s.nodes["node-1"]

	if node.ReservedBytes != 0 {
		t.Fatalf("ReservedBytes = %d, want 0", node.ReservedBytes)
	}

	if node.CommittedBytes != 600 {
		t.Fatalf("CommittedBytes = %d, want 600", node.CommittedBytes)
	}
}

func TestCommitReservationIsIdempotent(t *testing.T) {
	s := newReservationTestServer(1000)

	reservation, _, err := s.Reserve("file-a.txt", 600, 1)
	if err != nil {
		t.Fatalf("Reserve() error = %v", err)
	}

	first, err := s.CommitReservation(reservation.ID)
	if err != nil {
		t.Fatalf("first CommitReservation() error = %v", err)
	}

	second, err := s.CommitReservation(reservation.ID)
	if err != nil {
		t.Fatalf("second CommitReservation() error = %v", err)
	}

	if first.CommittedAt == nil || second.CommittedAt == nil ||
		!first.CommittedAt.Equal(*second.CommittedAt) {
		t.Fatal("repeated commit changed CommittedAt")
	}

	node := s.nodes["node-1"]

	if node.CommittedBytes != 600 {
		t.Fatalf("CommittedBytes = %d, want 600", node.CommittedBytes)
	}

	if node.ReservedBytes != 0 {
		t.Fatalf("ReservedBytes = %d, want 0", node.ReservedBytes)
	}
}

func TestCommitCancelledReservation(t *testing.T) {
	s := newReservationTestServer(1000)

	reservation, _, err := s.Reserve("file-a.txt", 600, 1)
	if err != nil {
		t.Fatalf("Reserve() error = %v", err)
	}

	if err := s.CancelReservation(reservation.ID); err != nil {
		t.Fatalf("CancelReservation() error = %v", err)
	}

	_, err = s.CommitReservation(reservation.ID)

	if !errors.Is(err, ErrReservationNotPending) {
		t.Fatalf("CommitReservation() error = %v, want ErrReservationNotPending", err)
	}

	node := s.nodes["node-1"]

	if node.ReservedBytes != 0 || node.CommittedBytes != 0 {
		t.Fatalf(
			"unexpected capacity: reserved=%d committed=%d",
			node.ReservedBytes,
			node.CommittedBytes,
		)
	}
}
func newReservationPersistenceFailureServer(t *testing.T) *Server {
	t.Helper()

	s := newReservationTestServer(1000)

	// An existing directory cannot be replaced by the reservation index file.
	s.reservationIndexPath = t.TempDir()

	return s
}

func TestReservePersistenceFailureDoesNotReserveCapacity(t *testing.T) {
	s := newReservationPersistenceFailureServer(t)

	_, _, err := s.Reserve("file-a.txt", 600, 1)
	if err == nil {
		t.Fatal("Reserve() error = nil, want persistence error")
	}

	node := s.nodes["node-1"]

	if node.ReservedBytes != 0 {
		t.Fatalf("ReservedBytes = %d, want 0", node.ReservedBytes)
	}

	if len(s.reservations) != 0 {
		t.Fatalf("reservations count = %d, want 0", len(s.reservations))
	}
}

func TestCancelReservationPersistenceFailureKeepsPending(t *testing.T) {
	s := newReservationTestServer(1000)

	reservation, _, err := s.Reserve("file-a.txt", 600, 1)
	if err != nil {
		t.Fatalf("Reserve() error = %v", err)
	}

	s.reservationIndexPath = t.TempDir()

	err = s.CancelReservation(reservation.ID)
	if err == nil {
		t.Fatal("CancelReservation() error = nil, want persistence error")
	}

	stored := s.reservations[reservation.ID]

	if stored.Status != ReservationPending {
		t.Fatalf("Status = %q, want %q", stored.Status, ReservationPending)
	}

	node := s.nodes["node-1"]

	if node.ReservedBytes != 600 {
		t.Fatalf("ReservedBytes = %d, want 600", node.ReservedBytes)
	}
}

func TestCommitReservationPersistenceFailureKeepsPending(t *testing.T) {
	s := newReservationTestServer(1000)

	reservation, _, err := s.Reserve("file-a.txt", 600, 1)
	if err != nil {
		t.Fatalf("Reserve() error = %v", err)
	}

	s.reservationIndexPath = t.TempDir()

	_, err = s.CommitReservation(reservation.ID)
	if err == nil {
		t.Fatal("CommitReservation() error = nil, want persistence error")
	}

	stored := s.reservations[reservation.ID]

	if stored.Status != ReservationPending {
		t.Fatalf("Status = %q, want %q", stored.Status, ReservationPending)
	}

	node := s.nodes["node-1"]

	if node.ReservedBytes != 600 {
		t.Fatalf("ReservedBytes = %d, want 600", node.ReservedBytes)
	}

	if node.CommittedBytes != 0 {
		t.Fatalf("CommittedBytes = %d, want 0", node.CommittedBytes)
	}
}
func TestCommitReservationRejectsCommittedCapacityOverflow(t *testing.T) {
	s := newReservationTestServer(1000)

	reservation, _, err := s.Reserve("file-a.txt", 600, 1)
	if err != nil {
		t.Fatalf("Reserve() error = %v", err)
	}

	node := s.nodes["node-1"]
	node.CommittedBytes = int64(^uint64(0) >> 1)
	s.nodes["node-1"] = node

	_, err = s.CommitReservation(reservation.ID)
	if err == nil {
		t.Fatal("CommitReservation() error = nil, want capacity validation error")
	}

	stored := s.reservations[reservation.ID]
	if stored.Status != ReservationPending {
		t.Fatalf("reservation status = %q, want %q", stored.Status, ReservationPending)
	}

	node = s.nodes["node-1"]
	if node.ReservedBytes != 600 {
		t.Fatalf("ReservedBytes = %d, want 600", node.ReservedBytes)
	}

	if node.CommittedBytes != int64(^uint64(0)>>1) {
		t.Fatalf("CommittedBytes = %d, want MaxInt64", node.CommittedBytes)
	}
}
func TestExpiredReservationRejectsReservedCapacityUnderflow(t *testing.T) {
	s := newReservationTestServer(1000)

	reservation, _, err := s.Reserve("file-underflow.txt", 600, 1)
	if err != nil {
		t.Fatalf("Reserve() error = %v", err)
	}

	s.mu.Lock()

	expired := s.reservations[reservation.ID]
	expired.ExpiresAt = time.Now().UTC().Add(-time.Second)
	s.reservations[reservation.ID] = expired

	node := s.nodes["node-1"]
	node.ReservedBytes = 100
	s.nodes["node-1"] = node

	err = s.releaseExpiredReservationsLocked(time.Now().UTC())
	s.mu.Unlock()
	if err == nil {
		t.Fatal("releaseExpiredReservationsLocked() error = nil, want capacity accounting error")
	}

	node = s.nodes["node-1"]
	if node.ReservedBytes != 100 {
		t.Errorf("ReservedBytes = %d, want 100", node.ReservedBytes)
	}

	current := s.reservations[reservation.ID]
	if current.Status != ReservationPending {
		t.Errorf("Status = %q, want %q", current.Status, ReservationPending)
	}
}
func TestMultipleExpiredReservationsRejectReservedCapacityUnderflow(t *testing.T) {
	s := newReservationTestServer(1000)

	first, _, err := s.Reserve("file-first.txt", 300, 1)
	if err != nil {
		t.Fatalf("first Reserve() error = %v", err)
	}

	second, _, err := s.Reserve("file-second.txt", 300, 1)
	if err != nil {
		t.Fatalf("second Reserve() error = %v", err)
	}

	s.mu.Lock()

	now := time.Now().UTC()
	for _, id := range []string{first.ID, second.ID} {
		reservation := s.reservations[id]
		reservation.ExpiresAt = now.Add(-time.Second)
		s.reservations[id] = reservation
	}

	node := s.nodes["node-1"]
	node.ReservedBytes = 500
	s.nodes["node-1"] = node

	err = s.releaseExpiredReservationsLocked(time.Now().UTC())
	s.mu.Unlock()
	if err == nil {
		t.Fatal("releaseExpiredReservationsLocked() error = nil, want capacity accounting error")
	}

	node = s.nodes["node-1"]
	if node.ReservedBytes != 500 {
		t.Errorf("ReservedBytes = %d, want 500", node.ReservedBytes)
	}

	for _, id := range []string{first.ID, second.ID} {
		reservation := s.reservations[id]
		if reservation.Status != ReservationPending {
			t.Errorf(
				"Reservation %s status = %q, want %q",
				id,
				reservation.Status,
				ReservationPending,
			)
		}
	}
}
func TestCancelReservationRejectsReservedCapacityUnderflow(t *testing.T) {
	s := newReservationTestServer(1000)

	reservation, _, err := s.Reserve("file-underflow.txt", 600, 1)
	if err != nil {
		t.Fatalf("Reserve() error = %v", err)
	}

	s.mu.Lock()
	node := s.nodes["node-1"]
	node.ReservedBytes = 100
	s.nodes["node-1"] = node
	s.mu.Unlock()

	err = s.CancelReservation(reservation.ID)
	if err == nil {
		t.Fatal("CancelReservation() error = nil, want capacity accounting error")
	}

	node = s.nodes["node-1"]
	if node.ReservedBytes != 100 {
		t.Fatalf("ReservedBytes = %d, want 100", node.ReservedBytes)
	}

	current := s.reservations[reservation.ID]
	if current.Status != ReservationPending {
		t.Fatalf(
			"reservation status = %q, want %q",
			current.Status,
			ReservationPending,
		)
	}
}
func TestReserveRejectsInvalidCapacityCounters(t *testing.T) {
	s := newReservationTestServer(1000)

	s.mu.Lock()
	node := s.nodes["node-1"]
	node.ReservedBytes = -100
	s.nodes["node-1"] = node
	s.mu.Unlock()

	_, _, err := s.Reserve("file-invalid-capacity.txt", 100, 1)
	if !errors.Is(err, ErrInsufficientNodes) {
		t.Fatalf("Reserve() error = %v, want ErrInsufficientNodes", err)
	}

	node = s.nodes["node-1"]
	if node.ReservedBytes != -100 {
		t.Fatalf("ReservedBytes = %d, want -100", node.ReservedBytes)
	}

	if len(s.reservations) != 0 {
		t.Fatalf("reservations count = %d, want 0", len(s.reservations))
	}
}
func TestCommitReservationIsAtomicAcrossNodes(t *testing.T) {
	s := newReservationTestServer(1000)

	node2 := s.nodes["node-1"]
	node2.ID = "node-2"
	node2.Address = "http://localhost:9002"
	s.nodes["node-2"] = node2

	reservation, _, err := s.Reserve("file-multi-node.txt", 600, 2)
	if err != nil {
		t.Fatalf("Reserve() error = %v", err)
	}

	if len(reservation.NodeIDs) != 2 {
		t.Fatalf("NodeIDs count = %d, want 2", len(reservation.NodeIDs))
	}

	firstNodeID := reservation.NodeIDs[0]
	invalidNodeID := reservation.NodeIDs[1]

	invalidNode := s.nodes[invalidNodeID]
	invalidNode.ReservedBytes--
	s.nodes[invalidNodeID] = invalidNode

	_, err = s.CommitReservation(reservation.ID)
	if err == nil {
		t.Fatal("CommitReservation() error = nil, want capacity accounting error")
	}

	stored := s.reservations[reservation.ID]
	if stored.Status != ReservationPending {
		t.Fatalf("reservation status = %q, want %q", stored.Status, ReservationPending)
	}

	firstNode := s.nodes[firstNodeID]
	if firstNode.ReservedBytes != 600 {
		t.Errorf("first node ReservedBytes = %d, want 600", firstNode.ReservedBytes)
	}
	if firstNode.CommittedBytes != 0 {
		t.Errorf("first node CommittedBytes = %d, want 0", firstNode.CommittedBytes)
	}

	invalidNode = s.nodes[invalidNodeID]
	if invalidNode.ReservedBytes != 599 {
		t.Errorf("invalid node ReservedBytes = %d, want 599", invalidNode.ReservedBytes)
	}
	if invalidNode.CommittedBytes != 0 {
		t.Errorf("invalid node CommittedBytes = %d, want 0", invalidNode.CommittedBytes)
	}
}
func TestExpiredReservationsAreAtomicAcrossNodes(t *testing.T) {
	s := newReservationTestServer(1000)

	node2 := s.nodes["node-1"]
	node2.ID = "node-2"
	node2.Address = "http://localhost:9002"
	s.nodes["node-2"] = node2

	first, _, err := s.Reserve("file-first.txt", 300, 2)
	if err != nil {
		t.Fatalf("first Reserve() error = %v", err)
	}

	second, _, err := s.Reserve("file-second.txt", 300, 2)
	if err != nil {
		t.Fatalf("second Reserve() error = %v", err)
	}

	s.mu.Lock()

	now := time.Now().UTC()
	for _, id := range []string{first.ID, second.ID} {
		reservation := s.reservations[id]
		reservation.ExpiresAt = now.Add(-time.Second)
		s.reservations[id] = reservation
	}

	// ظرفیت Node دوم را عمداً ناسازگار می‌کنیم.
	node := s.nodes["node-2"]
	node.ReservedBytes = 500
	s.nodes["node-2"] = node

	err = s.releaseExpiredReservationsLocked(now)
	s.mu.Unlock()

	if err == nil {
		t.Fatal("releaseExpiredReservationsLocked() error = nil, want capacity accounting error")
	}

	for _, id := range []string{first.ID, second.ID} {
		reservation := s.reservations[id]
		if reservation.Status != ReservationPending {
			t.Errorf(
				"Reservation %s status = %q, want %q",
				id,
				reservation.Status,
				ReservationPending,
			)
		}
	}

	node1 := s.nodes["node-1"]
	if node1.ReservedBytes != 600 {
		t.Errorf("node-1 ReservedBytes = %d, want 600", node1.ReservedBytes)
	}

	node2 = s.nodes["node-2"]
	if node2.ReservedBytes != 500 {
		t.Errorf("node-2 ReservedBytes = %d, want 500", node2.ReservedBytes)
	}
}
func TestCancelReservationIsAtomicAcrossNodes(t *testing.T) {
	s := newReservationTestServer(1000)

	node2 := s.nodes["node-1"]
	node2.ID = "node-2"
	node2.Address = "http://localhost:9002"
	s.nodes["node-2"] = node2

	reservation, _, err := s.Reserve("file-cancel-multi-node.txt", 600, 2)
	if err != nil {
		t.Fatalf("Reserve() error = %v", err)
	}

	if len(reservation.NodeIDs) != 2 {
		t.Fatalf("NodeIDs count = %d, want 2", len(reservation.NodeIDs))
	}

	invalidNodeID := reservation.NodeIDs[1]

	s.mu.Lock()
	node := s.nodes[invalidNodeID]
	node.ReservedBytes--
	s.nodes[invalidNodeID] = node
	s.mu.Unlock()

	err = s.CancelReservation(reservation.ID)
	if err == nil {
		t.Fatal("CancelReservation() error = nil, want capacity accounting error")
	}

	stored := s.reservations[reservation.ID]
	if stored.Status != ReservationPending {
		t.Fatalf("reservation status = %q, want %q", stored.Status, ReservationPending)
	}

	for _, nodeID := range reservation.NodeIDs {
		node := s.nodes[nodeID]
		want := int64(600)
		if nodeID == invalidNodeID {
			want = 599
		}

		if node.ReservedBytes != want {
			t.Errorf("%s ReservedBytes = %d, want %d", nodeID, node.ReservedBytes, want)
		}
		if node.CommittedBytes != 0 {
			t.Errorf("%s CommittedBytes = %d, want 0", nodeID, node.CommittedBytes)
		}
	}
}
func TestReservePersistenceFailureIsAtomicAcrossNodes(t *testing.T) {
	s := newReservationPersistenceFailureServer(t)

	s.nodes["node-2"] = Node{
		ID:            "node-2",
		Address:       "http://localhost:9002",
		DataDir:       "./data-node-2",
		TotalBytes:    1000,
		FreeBytes:     1000,
		ReservedBytes: 0,
		Status:        "online",
		LastHeartbeat: time.Now().UTC(),
	}

	_, selectedNodes, err := s.Reserve("file-multi-node.txt", 600, 2)
	if err == nil {
		t.Fatal("Reserve() error = nil, want persistence error")
	}

	if len(selectedNodes) != 0 {
		t.Fatalf("selected nodes = %d, want 0", len(selectedNodes))
	}

	for _, nodeID := range []string{"node-1", "node-2"} {
		node := s.nodes[nodeID]
		if node.ReservedBytes != 0 {
			t.Errorf(
				"node %s ReservedBytes = %d, want 0",
				nodeID,
				node.ReservedBytes,
			)
		}
	}

	if len(s.reservations) != 0 {
		t.Fatalf("reservations count = %d, want 0", len(s.reservations))
	}
}
func TestReserveStopsWhenExpiredReservationPersistenceFails(t *testing.T) {
	s := newReservationTestServer(1000)

	reservation, _, err := s.Reserve("file-expired.txt", 600, 1)
	if err != nil {
		t.Fatalf("initial Reserve() error = %v", err)
	}

	s.mu.Lock()
	expired := s.reservations[reservation.ID]
	expired.ExpiresAt = time.Now().UTC().Add(-time.Second)
	s.reservations[reservation.ID] = expired
	s.mu.Unlock()

	s.reservationIndexPath = t.TempDir()

	_, selectedNodes, err := s.Reserve("file-new.txt", 300, 1)
	if err == nil {
		t.Fatal("Reserve() error = nil, want expiration persistence error")
	}

	if len(selectedNodes) != 0 {
		t.Fatalf("selected nodes = %d, want 0", len(selectedNodes))
	}

	node := s.nodes["node-1"]
	if node.ReservedBytes != 600 {
		t.Errorf("ReservedBytes = %d, want 600", node.ReservedBytes)
	}

	current := s.reservations[reservation.ID]
	if current.Status != ReservationPending {
		t.Errorf("expired reservation status = %q, want %q",
			current.Status, ReservationPending)
	}

	if len(s.reservations) != 1 {
		t.Errorf("reservations count = %d, want 1", len(s.reservations))
	}
}
func TestCommitExpiredReservation(t *testing.T) {
	s := newReservationTestServer(1000)

	reservation, _, err := s.Reserve("file-expired.txt", 600, 1)
	if err != nil {
		t.Fatalf("Reserve() error = %v", err)
	}

	s.mu.Lock()
	expired := s.reservations[reservation.ID]
	expired.ExpiresAt = time.Now().UTC().Add(-time.Second)
	s.reservations[reservation.ID] = expired
	s.mu.Unlock()

	_, err = s.CommitReservation(reservation.ID)

	if !errors.Is(err, ErrReservationNotPending) {
		t.Fatalf("CommitReservation() error = %v, want ErrReservationNotPending", err)
	}

	stored := s.reservations[reservation.ID]
	if stored.Status != ReservationExpired {
		t.Fatalf("Status = %q, want %q", stored.Status, ReservationExpired)
	}

	node := s.nodes["node-1"]
	if node.ReservedBytes != 0 || node.CommittedBytes != 0 {
		t.Fatalf(
			"unexpected capacity: reserved=%d committed=%d",
			node.ReservedBytes,
			node.CommittedBytes,
		)
	}
}
