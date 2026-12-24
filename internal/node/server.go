package node

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"minigo/pkg/storage"
)

type Server struct {
	engine storage.Engine
}

func New(engine storage.Engine) (*Server, error) {
	if engine == nil {
		return nil, storage.ErrInvalidEngine
	}

	return &Server{engine: engine}, nil
}
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/health":
		s.handleHealth(w, r)

	case strings.HasPrefix(r.URL.EscapedPath(), "/objects/"):
		s.handleObject(w, r)

	default:
		http.NotFound(w, r)
	}
}
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{
		"status":  "ok",
		"service": "minigo-storage-node",
	})
}
func (s *Server) handleObject(w http.ResponseWriter, r *http.Request) {
	const prefix = "/objects/"

	escapedPath := r.URL.EscapedPath()
	if !strings.HasPrefix(escapedPath, prefix) {
		writeError(w, http.StatusBadRequest, "invalid object key")
		return
	}

	escapedKey := strings.TrimPrefix(escapedPath, prefix)

	key, err := url.PathUnescape(escapedKey)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid object key")
		return
	}

	if err := storage.ValidateKey(key); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	switch r.Method {
	case http.MethodPut:
		s.handlePut(w, r, key)

	case http.MethodGet:
		s.handleGet(w, r, key)

	case http.MethodHead:
		s.handleHead(w, r, key)

	case http.MethodDelete:
		s.handleDelete(w, r, key)

	default:
		w.Header().Set("Allow", "PUT, GET, HEAD, DELETE")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}
func (s *Server) handlePut(w http.ResponseWriter, r *http.Request, key string) {
	defer r.Body.Close()
	metadata := storage.ObjectMetadata{
		Filename:    r.Header.Get("X-Object-Filename"),
		ContentType: r.Header.Get("Content-Type"),
		UploadID:    r.Header.Get("X-Upload-ID"),
	}
	info, err := s.engine.Put(
		r.Context(),
		key,
		metadata,
		r.Body,
	)
	if err != nil {
		s.writeStorageError(w, err)
		return
	}

	writeJSON(w, http.StatusCreated, info)
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request, key string) {
	reader, info, err := s.engine.Get(r.Context(), key)
	if err != nil {
		s.writeStorageError(w, err)
		return
	}
	defer reader.Close()

	seeker, ok := reader.(io.ReadSeeker)
	if !ok {
		writeError(w, http.StatusInternalServerError, "storage reader does not support seeking")
		return
	}

	w.Header().Set("Content-Type", info.ContentType)
	w.Header().Set(
		"Content-Disposition",
		"inline; filename*=UTF-8''"+url.PathEscape(info.Filename),
	)

	if info.Checksum != "" {
		w.Header().Set("X-Checksum-SHA256", info.Checksum)
	}

	http.ServeContent(
		w,
		r,
		info.Filename,
		info.LastModified,
		seeker,
	)
}
func (s *Server) handleHead(w http.ResponseWriter, r *http.Request, key string) {
	info, err := s.engine.Stat(r.Context(), key)
	if err != nil {
		s.writeStorageError(w, err)
		return
	}

	setObjectHeaders(w, info)
	w.Header().Set("Content-Type", info.ContentType)
	w.Header().Set(
		"Content-Disposition",
		"attachment; filename*=UTF-8''"+url.PathEscape(info.Filename),
	)
	w.WriteHeader(http.StatusOK)
}
func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request, key string) {
	_, hasUploadID := r.Header[http.CanonicalHeaderKey("X-Upload-ID")]

	var err error

	if hasUploadID {
		err = s.engine.DeleteIfUploadID(
			r.Context(),
			key,
			r.Header.Get("X-Upload-ID"),
		)
	} else {
		err = s.engine.Delete(r.Context(), key)
	}

	if err != nil {
		s.writeStorageError(w, err)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}
func setObjectHeaders(w http.ResponseWriter, info storage.ObjectInfo) {
	w.Header().Set("Content-Length", formatInt(info.Size))

	if info.Checksum != "" {
		w.Header().Set("X-Checksum-SHA256", info.Checksum)
	}

	if !info.LastModified.IsZero() {
		w.Header().Set("Last-Modified", info.LastModified.UTC().Format(http.TimeFormat))
	}
}
func (s *Server) writeStorageError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, storage.ErrInvalidKey):
		writeError(w, http.StatusBadRequest, err.Error())

	case errors.Is(err, storage.ErrInvalidUploadID):
		writeError(w, http.StatusBadRequest, err.Error())

	case errors.Is(err, storage.ErrUploadIDMismatch):
		writeError(w, http.StatusConflict, err.Error())

	case errors.Is(err, storage.ErrObjectNotFound):
		writeError(w, http.StatusNotFound, err.Error())

	case errors.Is(err, storage.ErrObjectAlreadyExists):
		writeError(w, http.StatusConflict, err.Error())

	case errors.Is(err, context.Canceled):
		// The client has canceled the request. There is no useful
		// HTTP response to send on the canceled connection.
		return
	case errors.Is(err, context.DeadlineExceeded):
		writeError(w, http.StatusGatewayTimeout, "request deadline exceeded")

	default:
		writeError(w, http.StatusInternalServerError, "internal storage error")
	}
}
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{
		"error": message,
	})
}
func formatInt(value int64) string {
	return strconv.FormatInt(value, 10)
}

var _ http.Handler = (*Server)(nil)
