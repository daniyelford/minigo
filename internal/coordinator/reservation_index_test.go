package coordinator

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func validReservationIndexTestRecord() Reservation {
	createdAt := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)

	return Reservation{
		ID:            "reservation-1",
		ObjectKey:     "documents/report.pdf",
		RequiredBytes: 1024,
		Replicas:      1,
		NodeIDs:       []string{"node-1"},
		Status:        ReservationPending,
		CreatedAt:     createdAt,
		ExpiresAt:     createdAt.Add(2 * time.Minute),
	}
}

func TestReservationIndexSaveAndLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "coordinator", "reservations.json")

	original := map[string]Reservation{
		"reservation-1": validReservationIndexTestRecord(),
	}

	if err := saveReservationIndex(path, original); err != nil {
		t.Fatalf("save reservation index: %v", err)
	}

	loaded, err := loadReservationIndex(path)
	if err != nil {
		t.Fatalf("load reservation index: %v", err)
	}

	record, exists := loaded["reservation-1"]
	if !exists {
		t.Fatal("reservation record was not restored")
	}

	if record.ID != original["reservation-1"].ID {
		t.Errorf("unexpected reservation ID: %q", record.ID)
	}

	if record.ObjectKey != original["reservation-1"].ObjectKey {
		t.Errorf("unexpected object key: %q", record.ObjectKey)
	}

	if record.RequiredBytes != 1024 {
		t.Errorf("unexpected required bytes: %d", record.RequiredBytes)
	}

	if record.Status != ReservationPending {
		t.Errorf("unexpected status: %q", record.Status)
	}

	if len(record.NodeIDs) != 1 || record.NodeIDs[0] != "node-1" {
		t.Errorf("unexpected node IDs: %v", record.NodeIDs)
	}
}

func TestReservationIndexMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.json")

	reservations, err := loadReservationIndex(path)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(reservations) != 0 {
		t.Fatalf("expected empty index, got %d reservations", len(reservations))
	}
}

func TestReservationIndexCorruptFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "reservations.json")

	if err := os.WriteFile(path, []byte("{invalid json"), 0644); err != nil {
		t.Fatalf("write corrupt index: %v", err)
	}

	_, err := loadReservationIndex(path)
	if !errors.Is(err, ErrReservationIndexCorrupt) {
		t.Fatalf("expected ErrReservationIndexCorrupt, got %v", err)
	}
}

func TestReservationIndexRejectsInvalidHeader(t *testing.T) {
	tests := []struct {
		name string
		data string
	}{
		{
			name: "unsupported version",
			data: `{"version": 2, "reservations": {}}`,
		},
		{
			name: "nil reservations",
			data: `{"version": 1, "reservations": null}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "reservations.json")

			if err := os.WriteFile(path, []byte(tt.data), 0644); err != nil {
				t.Fatalf("write index: %v", err)
			}

			_, err := loadReservationIndex(path)
			if !errors.Is(err, ErrReservationIndexCorrupt) {
				t.Fatalf("expected ErrReservationIndexCorrupt, got %v", err)
			}
		})
	}
}

func TestReservationIndexRejectsInvalidReservations(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Reservation)
	}{
		{
			name: "empty reservation ID",
			mutate: func(r *Reservation) {
				r.ID = ""
			},
		},
		{
			name: "mismatched reservation ID",
			mutate: func(r *Reservation) {
				r.ID = "different-id"
			},
		},
		{
			name: "empty object key",
			mutate: func(r *Reservation) {
				r.ObjectKey = "   "
			},
		},
		{
			name: "negative required bytes",
			mutate: func(r *Reservation) {
				r.RequiredBytes = -1
			},
		},
		{
			name: "zero replicas",
			mutate: func(r *Reservation) {
				r.Replicas = 0
			},
		},
		{
			name: "replica count mismatch",
			mutate: func(r *Reservation) {
				r.Replicas = 2
			},
		},
		{
			name: "zero created at",
			mutate: func(r *Reservation) {
				r.CreatedAt = time.Time{}
			},
		},
		{
			name: "zero expires at",
			mutate: func(r *Reservation) {
				r.ExpiresAt = time.Time{}
			},
		},
		{
			name: "expires before created",
			mutate: func(r *Reservation) {
				r.ExpiresAt = r.CreatedAt
			},
		},
		{
			name: "unknown status",
			mutate: func(r *Reservation) {
				r.Status = ReservationStatus("unknown")
			},
		},
		{
			name: "pending with committed at",
			mutate: func(r *Reservation) {
				committedAt := r.CreatedAt.Add(time.Second)
				r.CommittedAt = &committedAt
			},
		},
		{
			name: "committed without committed at",
			mutate: func(r *Reservation) {
				r.Status = ReservationCommitted
				r.CommittedAt = nil
			},
		},
		{
			name: "committed with zero committed at",
			mutate: func(r *Reservation) {
				r.Status = ReservationCommitted
				committedAt := time.Time{}
				r.CommittedAt = &committedAt
			},
		},
		{
			name: "empty node ID",
			mutate: func(r *Reservation) {
				r.NodeIDs = []string{" "}
			},
		},
		{
			name: "duplicate node ID",
			mutate: func(r *Reservation) {
				r.Replicas = 2
				r.NodeIDs = []string{"node-1", "node-1"}
			},
		},
		{
			name: "unknown reconciled node ID",
			mutate: func(r *Reservation) {
				r.ReconciledNodeIDs = []string{"node-2"}
			},
		},
		{
			name: "duplicate reconciled node ID",
			mutate: func(r *Reservation) {
				r.ReconciledNodeIDs = []string{"node-1", "node-1"}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reservation := validReservationIndexTestRecord()
			tt.mutate(&reservation)

			index := reservationIndex{
				Version: reservationIndexVersion,
				Reservations: map[string]Reservation{
					"reservation-1": reservation,
				},
			}

			data, err := json.Marshal(index)
			if err != nil {
				t.Fatalf("marshal index: %v", err)
			}

			path := filepath.Join(t.TempDir(), "reservations.json")
			if err := os.WriteFile(path, data, 0644); err != nil {
				t.Fatalf("write index: %v", err)
			}

			_, err = loadReservationIndex(path)
			if !errors.Is(err, ErrReservationIndexCorrupt) {
				t.Fatalf(
					"expected ErrReservationIndexCorrupt, got %v",
					err,
				)
			}
		})
	}
}

func TestReservationIndexSaveRejectsEmptyPath(t *testing.T) {
	err := saveReservationIndex("", map[string]Reservation{})

	if err == nil {
		t.Fatal("expected error for empty path")
	}
}

func TestReservationIndexSaveRejectsInvalidDirectory(t *testing.T) {
	dir := t.TempDir()
	blockingFile := filepath.Join(dir, "not-a-directory")

	if err := os.WriteFile(blockingFile, []byte("block"), 0644); err != nil {
		t.Fatalf("create blocking file: %v", err)
	}

	path := filepath.Join(blockingFile, "reservations.json")

	err := saveReservationIndex(path, map[string]Reservation{})
	if err == nil {
		t.Fatal("expected directory creation error")
	}
}

func TestReservationIndexSaveRejectsDirectoryAsDestination(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "reservations.json")

	if err := os.Mkdir(path, 0755); err != nil {
		t.Fatalf("create destination directory: %v", err)
	}

	err := saveReservationIndex(path, map[string]Reservation{})
	if err == nil {
		t.Fatal("expected rename error")
	}

	info, statErr := os.Stat(path)
	if statErr != nil {
		t.Fatalf("destination directory should remain: %v", statErr)
	}

	if !info.IsDir() {
		t.Fatal("destination should remain a directory")
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read parent directory: %v", err)
	}

	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".reservations-") {
			t.Errorf("temporary file was not cleaned up: %s", entry.Name())
		}
	}
}

func TestReservationIndexSaveAndLoadCommittedReservation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "reservations.json")

	record := validReservationIndexTestRecord()
	record.Status = ReservationCommitted

	committedAt := record.CreatedAt.Add(time.Minute)
	record.CommittedAt = &committedAt
	record.ReconciledNodeIDs = []string{"node-1"}

	original := map[string]Reservation{
		record.ID: record,
	}

	if err := saveReservationIndex(path, original); err != nil {
		t.Fatalf("save reservation index: %v", err)
	}

	loaded, err := loadReservationIndex(path)
	if err != nil {
		t.Fatalf("load reservation index: %v", err)
	}

	got, exists := loaded[record.ID]
	if !exists {
		t.Fatal("committed reservation was not restored")
	}

	if got.Status != ReservationCommitted {
		t.Fatalf("status = %q, want %q", got.Status, ReservationCommitted)
	}

	if got.CommittedAt == nil || !got.CommittedAt.Equal(committedAt) {
		t.Fatalf("unexpected committed_at: %v", got.CommittedAt)
	}

	if len(got.ReconciledNodeIDs) != 1 || got.ReconciledNodeIDs[0] != "node-1" {
		t.Fatalf("unexpected reconciled node IDs: %v", got.ReconciledNodeIDs)
	}
}
