package coordinator

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

var ErrReservationIndexCorrupt = errors.New("reservation index is corrupted")

const reservationIndexVersion = 1

type reservationIndex struct {
	Version      int                    `json:"version"`
	Reservations map[string]Reservation `json:"reservations"`
}

func loadReservationIndex(path string) (map[string]Reservation, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return make(map[string]Reservation), nil
		}

		return nil, fmt.Errorf("read reservation index: %w", err)
	}

	var index reservationIndex

	if err := json.Unmarshal(data, &index); err != nil {
		return nil, fmt.Errorf(
			"%w: %v",
			ErrReservationIndexCorrupt,
			err,
		)
	}

	if index.Version != reservationIndexVersion ||
		index.Reservations == nil {
		return nil, ErrReservationIndexCorrupt
	}

	for id, reservation := range index.Reservations {
		if id == "" ||
			reservation.ID != id ||
			strings.TrimSpace(reservation.ObjectKey) == "" ||
			reservation.RequiredBytes < 0 ||
			reservation.Replicas < 1 ||
			len(reservation.NodeIDs) != reservation.Replicas ||
			reservation.CreatedAt.IsZero() ||
			reservation.ExpiresAt.IsZero() ||
			!reservation.ExpiresAt.After(reservation.CreatedAt) {
			return nil, fmt.Errorf(
				"%w: invalid reservation %q",
				ErrReservationIndexCorrupt,
				id,
			)
		}

		switch reservation.Status {
		case ReservationPending, ReservationCancelled, ReservationExpired:
			if reservation.CommittedAt != nil {
				return nil, fmt.Errorf(
					"%w: unexpected committed_at for reservation %q",
					ErrReservationIndexCorrupt,
					id,
				)
			}

		case ReservationCommitted:
			if reservation.CommittedAt == nil ||
				reservation.CommittedAt.IsZero() {
				return nil, fmt.Errorf(
					"%w: missing committed_at for reservation %q",
					ErrReservationIndexCorrupt,
					id,
				)
			}

		default:
			return nil, fmt.Errorf(
				"%w: invalid status %q for reservation %q",
				ErrReservationIndexCorrupt,
				reservation.Status,
				id,
			)
		}

		seenNodes := make(map[string]struct{}, len(reservation.NodeIDs))

		for _, nodeID := range reservation.NodeIDs {
			if strings.TrimSpace(nodeID) == "" {
				return nil, fmt.Errorf(
					"%w: empty node ID in reservation %q",
					ErrReservationIndexCorrupt,
					id,
				)
			}

			if _, exists := seenNodes[nodeID]; exists {
				return nil, fmt.Errorf(
					"%w: duplicate node ID in reservation %q",
					ErrReservationIndexCorrupt,
					id,
				)
			}

			seenNodes[nodeID] = struct{}{}
		}

		seenReconciled := make(map[string]struct{}, len(reservation.ReconciledNodeIDs))

		for _, nodeID := range reservation.ReconciledNodeIDs {
			if _, exists := seenNodes[nodeID]; !exists {
				return nil, fmt.Errorf(
					"%w: unknown reconciled node in reservation %q",
					ErrReservationIndexCorrupt,
					id,
				)
			}

			if _, exists := seenReconciled[nodeID]; exists {
				return nil, fmt.Errorf(
					"%w: duplicate reconciled node in reservation %q",
					ErrReservationIndexCorrupt,
					id,
				)
			}

			seenReconciled[nodeID] = struct{}{}
		}

		index.Reservations[id] = reservation
	}

	return index.Reservations, nil
}

func saveReservationIndex(
	path string,
	reservations map[string]Reservation,
) error {
	if strings.TrimSpace(path) == "" {
		return errors.New("reservation index path is empty")
	}

	dir := filepath.Dir(path)

	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf(
			"create reservation index directory: %w",
			err,
		)
	}

	index := reservationIndex{
		Version:      reservationIndexVersion,
		Reservations: reservations,
	}

	data, err := json.MarshalIndent(index, "", "  ")
	if err != nil {
		return fmt.Errorf("encode reservation index: %w", err)
	}

	tempFile, err := os.CreateTemp(dir, ".reservations-*.tmp")
	if err != nil {
		return fmt.Errorf(
			"create temporary reservation index: %w",
			err,
		)
	}

	tempPath := tempFile.Name()
	defer os.Remove(tempPath)

	if _, err := tempFile.Write(data); err != nil {
		_ = tempFile.Close()
		return fmt.Errorf("write reservation index: %w", err)
	}

	if err := tempFile.Sync(); err != nil {
		_ = tempFile.Close()
		return fmt.Errorf("sync reservation index: %w", err)
	}

	if err := tempFile.Close(); err != nil {
		return fmt.Errorf("close reservation index: %w", err)
	}

	if err := os.Rename(tempPath, path); err != nil {
		return fmt.Errorf("replace reservation index: %w", err)
	}

	return nil
}
