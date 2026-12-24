package object

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"minigo/internal/coordinator"
	internalErrors "minigo/internal/internalErrors"
	"minigo/pkg/storage"
)

func (s *ObjectService) Upload(
	ctx context.Context,
	key string,
	size int64,
	metadata storage.ObjectMetadata,
	source io.Reader,
) (storage.ObjectInfo, error) {
	var empty storage.ObjectInfo

	if ctx == nil || source == nil || size < 0 || size == math.MaxInt64 {
		return empty, ErrInvalidUpload
	}

	if err := ctx.Err(); err != nil {
		return empty, err
	}

	if err := storage.ValidateKey(key); err != nil {
		return empty, err
	}

	// Avoid unnecessary reservation and upload for existing objects.
	_, err := s.catalog.Get(ctx, key)
	if err == nil {
		return empty, storage.ErrObjectAlreadyExists
	}
	if !errors.Is(err, internalErrors.ErrObjectRecordNotFound) {
		return empty, fmt.Errorf("check object catalog: %w", err)
	}

	// Continue with upload.

	reservation, selected, err := s.placement.Reserve(ctx, key, size, 1)
	if err != nil {
		return empty, fmt.Errorf("reserve storage capacity: %w", err)
	}

	cancelReservation := func() error {
		cleanupCtx, cancel := context.WithTimeout(
			context.Background(),
			10*time.Second,
		)
		defer cancel()

		err := s.placement.CancelReservation(cleanupCtx, reservation.ID)
		if errors.Is(err, coordinator.ErrReservationNotFound) ||
			errors.Is(err, coordinator.ErrReservationNotPending) {
			return nil
		}

		return err
	}

	if reservation.ID == "" || reservation.ObjectKey != key ||
		reservation.RequiredBytes != size || reservation.Replicas != 1 ||
		len(reservation.NodeIDs) != 1 || len(selected) != 1 ||
		reservation.Status != coordinator.ReservationPending ||
		reservation.NodeIDs[0] == "" || selected[0].ID == "" ||
		reservation.NodeIDs[0] != selected[0].ID {
		return empty, errors.Join(
			ErrInvalidPlacement,
			cancelReservation(),
		)
	}
	metadata.UploadID = reservation.ID
	node, err := s.nodes.GetNode(ctx, reservation.NodeIDs[0])
	if err != nil {
		return empty, errors.Join(
			fmt.Errorf("get selected storage node: %w", err),
			cancelReservation(),
		)
	}

	if node.ID == "" ||
		node.Address == "" ||
		node.Status != "online" ||
		node.ID != selected[0].ID {
		return empty, errors.Join(
			ErrStorageNodeOffline,
			cancelReservation(),
		)
	}

	if err := ctx.Err(); err != nil {
		return empty, errors.Join(err, cancelReservation())
	}

	filename := strings.TrimSpace(metadata.Filename)
	if filename == "" {
		filename = filepath.Base(key)
	}

	contentType := strings.TrimSpace(metadata.ContentType)
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	metadata.Filename = filename
	metadata.ContentType = contentType

	// Read at most one byte beyond the declared size.
	// Use a separate context for compensation so request cancellation
	// does not prevent cleanup.
	cleanup := func() error {
		cleanupCtx, cancel := context.WithTimeout(
			context.Background(),
			10*time.Second,
		)
		defer cancel()

		err := s.nodeClient.DeleteIfUploadID(
			cleanupCtx,
			node,
			key,
			reservation.ID,
		)

		// A 404 means the object was never written or is already absent.
		if nodeErr, ok := errors.AsType[*NodeHTTPError](err); ok &&
			nodeErr.StatusCode == http.StatusNotFound {
			return nil
		}

		return classifyNodeError(err)
	}

	// Read at most one byte beyond the declared size.
	limitedSource := io.LimitReader(source, size+1)

	info, err := s.nodeClient.Put(
		ctx,
		node,
		key,
		metadata,
		limitedSource,
	)
	if err != nil {
		return empty, errors.Join(
			fmt.Errorf("upload object to storage node: %w", classifyNodeError(err)),
			cleanup(),
			cancelReservation(),
		)
	}

	// Use a separate context for compensation so request cancellation
	// does not prevent cleanup.

	if info.Key != key ||
		info.Size != size ||
		info.Filename != filename ||
		info.ContentType != contentType {
		return empty, errors.Join(
			ErrObjectSizeMismatch,
			cleanup(),
			cancelReservation(),
		)
	}

	if err := ctx.Err(); err != nil {
		return empty, errors.Join(err, cleanup(), cancelReservation())
	}

	record := ObjectRecord{
		Info:   info,
		NodeID: node.ID,
	}

	if err := s.catalog.StoreIfAbsent(ctx, key, record); err != nil {
		if errors.Is(err, internalErrors.ErrObjectRecordAlreadyExists) {
			err = storage.ErrObjectAlreadyExists
		}

		return empty, errors.Join(
			fmt.Errorf("store object record: %w", err),
			cleanup(),
			cancelReservation(),
		)
	}

	if _, commitErr := s.placement.CommitReservation(ctx, reservation.ID); commitErr != nil {
		// The first Commit may have succeeded even if its response was lost.
		// Retry with the same reservation ID using an independent context.
		retryCtx, retryCancel := context.WithTimeout(
			context.Background(),
			10*time.Second,
		)

		_, retryErr := s.placement.CommitReservation(
			retryCtx,
			reservation.ID,
		)

		retryCancel()

		if retryErr == nil {
			// The retry confirmed that the reservation is committed.
			// Keep both the Node object and Catalog record.
			return info, nil
		}

		// These responses confirm that the reservation cannot be committed.
		// In this case, compensating cleanup is safe.
		if errors.Is(retryErr, coordinator.ErrReservationNotFound) ||
			errors.Is(retryErr, coordinator.ErrReservationNotPending) {

			cleanupErr := cleanup()

			catalogCtx, catalogCancel := context.WithTimeout(
				context.Background(),
				10*time.Second,
			)
			catalogErr := s.catalog.Delete(catalogCtx, key)
			catalogCancel()

			cancelErr := cancelReservation()

			return empty, errors.Join(
				fmt.Errorf("commit storage reservation: %w", commitErr),
				fmt.Errorf("retry commit storage reservation: %w", retryErr),
				cleanupErr,
				catalogErr,
				cancelErr,
			)
		}

		// The outcome is still unknown. Do not delete the object or its
		// Catalog record because the Coordinator may already have committed it.
		return empty, fmt.Errorf(
			"commit outcome unknown; object retained for reconciliation: %w",
			errors.Join(commitErr, retryErr),
		)
	}
	return info, nil
}
