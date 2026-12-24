package object

import (
	"context"

	"minigo/internal/coordinator"
)

// PlacementManager manages storage capacity reservations.
type PlacementManager interface {
	Reserve(
		ctx context.Context,
		objectKey string,
		requiredBytes int64,
		replicas int,
	) (coordinator.Reservation, []coordinator.Node, error)

	CommitReservation(
		ctx context.Context,
		id string,
	) (coordinator.Reservation, error)

	CancelReservation(
		ctx context.Context,
		id string,
	) error
}

// NodeProvider retrieves storage node information.
type NodeProvider interface {
	GetNode(
		ctx context.Context,
		id string,
	) (coordinator.Node, error)
}

// ObjectRecord contains object metadata and its storage location.
type ObjectRecord = coordinator.ObjectRecord

// ObjectCatalog provides access to object metadata.
type ObjectCatalog interface {
	Get(
		ctx context.Context,
		key string,
	) (ObjectRecord, error)

	Store(
		ctx context.Context,
		key string,
		record ObjectRecord,
	) error

	Delete(
		ctx context.Context,
		key string,
	) error

	StoreIfAbsent(
		ctx context.Context,
		key string,
		record ObjectRecord,
	) error

	MarkDeleting(ctx context.Context, key string, expected ObjectRecord) error

	DeleteIfMatch(ctx context.Context, key string, expected ObjectRecord) error

	ListDeleting(ctx context.Context) ([]ObjectRecord, error)
}
