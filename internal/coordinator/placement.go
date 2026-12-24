package coordinator

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"time"
)

var (
	ErrInvalidPlacementRequest = errors.New("invalid placement request")
	ErrInsufficientNodes       = errors.New("insufficient eligible storage nodes")
)

type placementCandidate struct {
	node  Node
	score float64
}

// SelectNodes selects storage nodes using weighted rendezvous hashing.
//
// Only online nodes with enough free space are considered.
// The result is deterministic for the same object key and node state.

func (s *Server) SelectNodes(
	objectKey string,
	requiredBytes int64,
	replicas int,
) ([]Node, error) {
	if objectKey == "" || requiredBytes < 0 || replicas < 1 {
		return nil, ErrInvalidPlacementRequest
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.releaseExpiredReservationsLocked(time.Now().UTC()); err != nil {
		return nil, err
	}

	return s.selectNodesLocked(objectKey, requiredBytes, replicas)
}

func (s *Server) selectNodesLocked(
	objectKey string,
	requiredBytes int64,
	replicas int,
) ([]Node, error) {
	candidates := make([]placementCandidate, 0, len(s.nodes))

	for _, node := range s.nodes {
		if node.Status != "online" {
			continue
		}

		// Reject invalid capacity counters before subtraction.
		if node.FreeBytes < 0 ||
			node.ReservedBytes < 0 ||
			node.CommittedBytes < 0 {
			continue
		}

		if node.ReservedBytes > node.FreeBytes {
			continue
		}

		remainingBytes := node.FreeBytes - node.ReservedBytes

		if node.CommittedBytes > remainingBytes {
			continue
		}

		availableBytes := remainingBytes - node.CommittedBytes

		if availableBytes < requiredBytes || availableBytes <= 0 {
			continue
		}

		score := rendezvousScore(
			objectKey,
			node.ID,
			availableBytes,
		)

		candidates = append(candidates, placementCandidate{
			node:  node,
			score: score,
		})
	}

	if len(candidates) < replicas {
		return nil, fmt.Errorf(
			"%w: requested=%d available=%d",
			ErrInsufficientNodes,
			replicas,
			len(candidates),
		)
	}

	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].score == candidates[j].score {
			return candidates[i].node.ID < candidates[j].node.ID
		}

		return candidates[i].score < candidates[j].score
	})

	selected := make([]Node, 0, replicas)

	for i := 0; i < replicas; i++ {
		selected = append(selected, candidates[i].node)
	}

	return selected, nil
}
func rendezvousScore(objectKey, nodeID string, weight int64) float64 {
	input := objectKey + "\x00" + nodeID
	hash := sha256.Sum256([]byte(input))

	value := binary.BigEndian.Uint64(hash[:8])

	u := (float64(value) + 1) / (float64(math.MaxUint64) + 1)

	if u >= 1 {
		u = math.Nextafter(1, 0)
	}

	if u <= 0 {
		u = math.SmallestNonzeroFloat64
	}

	return -math.Log(u) / float64(weight)
}

type placementRequest struct {
	ObjectKey     string `json:"object_key"`
	RequiredBytes int64  `json:"required_bytes"`
	Replicas      int    `json:"replicas"`
}

type placementNode struct {
	ID        string `json:"id"`
	Address   string `json:"address"`
	FreeBytes int64  `json:"free_bytes"`
}

type placementResponse struct {
	ObjectKey string          `json:"object_key"`
	Replicas  int             `json:"replicas"`
	Nodes     []placementNode `json:"nodes"`
}

func (s *Server) handlePlacement(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)

	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	var req placementRequest

	if err := decoder.Decode(&req); err != nil {
		http.Error(w, "invalid JSON request", http.StatusBadRequest)
		return
	}

	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		http.Error(w, "request must contain one JSON object", http.StatusBadRequest)
		return
	}

	selected, err := s.SelectNodes(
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

		http.Error(w, "placement failed", http.StatusInternalServerError)
		return
	}

	result := placementResponse{
		ObjectKey: req.ObjectKey,
		Replicas:  len(selected),
		Nodes:     make([]placementNode, 0, len(selected)),
	}

	for _, node := range selected {
		result.Nodes = append(result.Nodes, placementNode{
			ID:        node.ID,
			Address:   node.Address,
			FreeBytes: node.FreeBytes,
		})
	}

	writeJSON(w, http.StatusOK, result)
}
