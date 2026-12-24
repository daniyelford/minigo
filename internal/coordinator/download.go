package coordinator

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

func (s *Server) handleDownload(w http.ResponseWriter, r *http.Request) {
	// escapedPath := r.URL.EscapedPath()
	// escapedKey := strings.TrimPrefix(escapedPath, "/objects/")

	// key, err := url.PathUnescape(escapedKey)
	// if err != nil || key == "" {
	// 	http.Error(w, "invalid object key", http.StatusBadRequest)
	// 	return
	// }
	key, err := objectKeyFromRequest(r, "/objects/")
	if err != nil {
		http.Error(w, "invalid object key", http.StatusBadRequest)
		return
	}
	s.mu.RLock()
	record, exists := s.objects[key]

	var selectedNode Node
	if exists {
		selectedNode, exists = s.nodes[record.NodeID]
	}
	s.mu.RUnlock()

	if !exists {
		http.Error(w, "object not found", http.StatusNotFound)
		return
	}

	if selectedNode.Status != "online" {
		http.Error(w, "storage node is offline", http.StatusServiceUnavailable)
		return
	}

	nodeURL, err := url.Parse(selectedNode.Address)
	if err != nil ||
		(nodeURL.Scheme != "http" && nodeURL.Scheme != "https") ||
		nodeURL.Host == "" ||
		nodeURL.User != nil ||
		nodeURL.RawQuery != "" ||
		nodeURL.Fragment != "" {
		http.Error(w, "invalid storage node address", http.StatusBadGateway)
		return
	}

	targetURL := strings.TrimRight(selectedNode.Address, "/") +
		"/objects/" + url.PathEscape(key)

	nodeRequest, err := http.NewRequestWithContext(
		r.Context(),
		http.MethodGet,
		targetURL,
		nil,
	)
	if err != nil {
		http.Error(w, "cannot create storage request", http.StatusInternalServerError)
		return
	}

	client := s.nodeClient
	if client == nil {
		client = defaultNodeHTTPClient
	}

	nodeResponse, err := client.Do(nodeRequest)

	if err != nil {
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

	if nodeResponse.StatusCode == http.StatusNotFound {
		http.Error(w, "object not found on storage node", http.StatusNotFound)
		return
	}

	if nodeResponse.StatusCode != http.StatusOK {
		http.Error(w, "storage node rejected download", http.StatusBadGateway)
		return
	}

	if nodeResponse.ContentLength >= 0 &&
		nodeResponse.ContentLength != record.Info.Size {
		http.Error(w, "storage node returned an invalid object size", http.StatusBadGateway)
		return
	}

	nodeChecksum := nodeResponse.Header.Get("X-Checksum-Sha256")
	if nodeChecksum == "" ||
		!strings.EqualFold(nodeChecksum, record.Info.Checksum) {
		http.Error(w, "storage node returned an invalid checksum", http.StatusBadGateway)
		return
	}

	contentType := record.Info.ContentType
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	filename := record.Info.Filename
	if filename == "" {
		filename = key[strings.LastIndex(key, "/")+1:]
	}

	w.Header().Set("Content-Type", contentType)
	w.Header().Set(
		"Content-Disposition",
		"attachment; filename*=UTF-8''"+url.PathEscape(filename),
	)
	w.Header().Set("Content-Length", strconv.FormatInt(record.Info.Size, 10))
	w.Header().Set("X-Checksum-Sha256", record.Info.Checksum)

	if !record.Info.LastModified.IsZero() {
		w.Header().Set(
			"Last-Modified",
			record.Info.LastModified.UTC().Format(http.TimeFormat),
		)
	}

	w.WriteHeader(http.StatusOK)
	copied, copyErr := io.CopyN(w, nodeResponse.Body, record.Info.Size)
	if copyErr != nil || copied != record.Info.Size {
		log.Printf(
			"coordinator: incomplete download for object %q from node %q: copied %d of %d bytes: %v",
			key,
			selectedNode.ID,
			copied,
			record.Info.Size,
			copyErr,
		)
	}
}
