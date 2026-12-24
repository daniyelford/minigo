package coordinator

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"minigo/internal/internalErrors"
	"minigo/pkg/storage"
)

const maxUploadResponseBytes = 1 << 20

type uploadResponse struct {
	Object storage.ObjectInfo `json:"object"`
	NodeID string             `json:"node_id"`
}

// handleUpload reserves capacity and streams the object to one Storage Node.
// The reservation is committed only after the Storage Node confirms the upload.
func (s *Server) handleUpload(w http.ResponseWriter, r *http.Request) {
	if r.ContentLength < 0 {
		http.Error(w, "Content-Length is required", http.StatusLengthRequired)
		return
	}

	key, err := objectKeyFromRequest(r, "/objects/")
	if err != nil {
		http.Error(w, "invalid object key", http.StatusBadRequest)
		return
	}

	// Version one supports a single replica.
	reservation, selected, err := s.Reserve(key, r.ContentLength, 1)
	if err != nil {
		switch {
		case errors.Is(err, ErrInvalidPlacementRequest):
			http.Error(w, err.Error(), http.StatusBadRequest)
		case errors.Is(err, ErrInsufficientNodes):
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		default:
			http.Error(w, "reservation failed", http.StatusInternalServerError)
		}
		return
	}

	cancelReservation := func() {
		_ = s.CancelReservation(reservation.ID)
	}

	if len(selected) != 1 {
		cancelReservation()
		http.Error(w, "invalid storage node selection", http.StatusInternalServerError)
		return
	}

	selectedNode := selected[0]

	nodeURL, err := url.Parse(selectedNode.Address)
	if err != nil ||
		(nodeURL.Scheme != "http" && nodeURL.Scheme != "https") ||
		nodeURL.Host == "" ||
		nodeURL.User != nil ||
		nodeURL.RawQuery != "" ||
		nodeURL.Fragment != "" {
		cancelReservation()
		http.Error(w, "invalid storage node address", http.StatusBadGateway)
		return
	}

	uploadURL := strings.TrimRight(selectedNode.Address, "/") +
		"/objects/" + url.PathEscape(key)

	nodeRequest, err := http.NewRequestWithContext(
		r.Context(),
		http.MethodPut,
		uploadURL,
		r.Body,
	)
	if err != nil {
		cancelReservation()
		http.Error(w, "cannot create storage request", http.StatusInternalServerError)
		return
	}

	nodeRequest.ContentLength = r.ContentLength
	filename := strings.TrimSpace(r.Header.Get("X-Object-Filename"))
	if filename == "" {
		filename = key[strings.LastIndex(key, "/")+1:]
	}

	contentType := strings.TrimSpace(r.Header.Get("Content-Type"))
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	nodeRequest.Header.Set("X-Object-Filename", filename)
	nodeRequest.Header.Set("Content-Type", contentType)

	// No overall timeout: large object uploads may take longer.
	// Transport-level timeouts limit connection setup and response headers.
	client := s.nodeClient
	if client == nil {
		client = defaultNodeHTTPClient
	}
	nodeResponse, err := client.Do(nodeRequest)
	if err != nil {
		cancelReservation()

		switch {
		case errors.Is(err, context.Canceled):
			// The incoming request was canceled.
			return

		case errors.Is(err, context.DeadlineExceeded):
			http.Error(
				w,
				"storage node request timed out",
				http.StatusGatewayTimeout,
			)

		default:
			var networkErr net.Error

			if errors.As(err, &networkErr) && networkErr.Timeout() {
				http.Error(
					w,
					"storage node request timed out",
					http.StatusGatewayTimeout,
				)
				return
			}

			http.Error(
				w,
				"storage node unavailable",
				http.StatusServiceUnavailable,
			)
		}

		return
	}
	defer nodeResponse.Body.Close()

	if nodeResponse.StatusCode != http.StatusCreated {
		cancelReservation()

		if nodeResponse.StatusCode == http.StatusConflict {
			http.Error(w, "object already exists on storage node", http.StatusConflict)
			return
		}

		http.Error(w, "storage node rejected upload", http.StatusBadGateway)
		return
	}

	var objectInfo storage.ObjectInfo

	decoder := json.NewDecoder(
		io.LimitReader(nodeResponse.Body, maxUploadResponseBytes),
	)

	if err := decoder.Decode(&objectInfo); err != nil ||
		objectInfo.Key != key ||
		objectInfo.Size != r.ContentLength ||
		len(objectInfo.Checksum) != 64 {
		cancelReservation()
		if cleanupErr := cleanupStoredObject(selectedNode.Address, key); cleanupErr != nil {
			log.Printf(
				"coordinator: cleanup failed for object %q on node %q (%s): %v",
				key,
				selectedNode.ID,
				selectedNode.Address,
				cleanupErr,
			)
		}
		http.Error(w, "invalid storage node response", http.StatusBadGateway)
		return
	}

	if _, err := hex.DecodeString(objectInfo.Checksum); err != nil {
		cancelReservation()

		if cleanupErr := cleanupStoredObject(selectedNode.Address, key); cleanupErr != nil {
			log.Printf(
				"coordinator: cleanup failed for object %q on node %q (%s): %v",
				key,
				selectedNode.ID,
				selectedNode.Address,
				cleanupErr,
			)
		}
		http.Error(w, "invalid storage checksum", http.StatusBadGateway)
		return
	}

	record := objectRecord{
		Info:   objectInfo,
		NodeID: selectedNode.ID,
	}

	// Persist the catalog record before committing capacity.
	if err := s.StoreIfAbsent(key, record); err != nil {
		cancelReservation()
		if cleanupErr := cleanupStoredObject(selectedNode.Address, key); cleanupErr != nil {
			log.Printf(
				"coordinator: cleanup failed for object %q on node %q (%s): %v",
				key,
				selectedNode.ID,
				selectedNode.Address,
				cleanupErr,
			)
		}

		if errors.Is(err, internalErrors.ErrObjectRecordAlreadyExists) {
			http.Error(
				w,
				"object already exists",
				http.StatusConflict,
			)
			return
		}

		http.Error(
			w,
			"failed to persist object metadata",
			http.StatusInternalServerError,
		)
		return
	}

	// Commit capacity only after the catalog record is persisted.
	if _, err := s.CommitReservation(reservation.ID); err != nil {
		// Roll back the catalog entry before removing the stored object.
		if deleteErr := s.Delete(key); deleteErr != nil {
			http.Error(
				w,
				"storage commit failed and catalog rollback failed",
				http.StatusInternalServerError,
			)
			return
		}

		if cleanupErr := cleanupStoredObject(selectedNode.Address, key); cleanupErr != nil {
			log.Printf(
				"coordinator: cleanup failed for object %q on node %q (%s): %v",
				key,
				selectedNode.ID,
				selectedNode.Address,
				cleanupErr,
			)
		}
		cancelReservation()

		http.Error(
			w,
			"storage commit failed",
			http.StatusInternalServerError,
		)
		return
	}

	writeJSON(w, http.StatusCreated, uploadResponse{
		Object: objectInfo,
		NodeID: selectedNode.ID,
	})
}

// cleanupStoredObject removes an object after an upload that could not
// be completed by the Coordinator.
func cleanupStoredObject(address, key string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	target := strings.TrimRight(address, "/") +
		"/objects/" + url.PathEscape(key)

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodDelete,
		target,
		nil,
	)
	if err != nil {
		return fmt.Errorf("create cleanup request: %w", err)
	}

	response, err := defaultNodeHTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("send cleanup request: %w", err)
	}
	defer response.Body.Close()

	// A missing object already satisfies the cleanup requirement.
	if response.StatusCode == http.StatusNotFound {
		return nil
	}

	if response.StatusCode < http.StatusOK ||
		response.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf(
			"storage node returned HTTP %d during cleanup",
			response.StatusCode,
		)
	}

	return nil
}

// Keep fmt available for additional upload diagnostics.
