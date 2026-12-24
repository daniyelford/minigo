package controllers

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"

	objectservice "minigo/internal/services/object"
	"minigo/pkg/storage"
)

type ObjectController struct {
	objects objectservice.Service
}

func NewObjectController(objects objectservice.Service) (*ObjectController, error) {
	if objects == nil {
		return nil, errors.New("object service is required")
	}

	return &ObjectController{
		objects: objects,
	}, nil
}

type errorResponse struct {
	Error string `json:"error"`
}

func writeError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	_ = json.NewEncoder(w).Encode(errorResponse{
		Error: message,
	})
}
func writeObjectError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, context.Canceled):
		// The client has canceled the request. There is no useful
		// HTTP response to send on the canceled connection.
		return

	case errors.Is(err, context.DeadlineExceeded),
		errors.Is(err, objectservice.ErrStorageNodeTimeout):
		writeError(w, http.StatusGatewayTimeout, "request deadline exceeded")

	case errors.Is(err, storage.ErrInvalidKey),
		errors.Is(err, objectservice.ErrInvalidUpload):
		writeError(w, http.StatusBadRequest, "invalid request")

	case errors.Is(err, storage.ErrObjectNotFound):
		writeError(w, http.StatusNotFound, "object not found")

	case errors.Is(err, storage.ErrObjectAlreadyExists):
		writeError(w, http.StatusConflict, "object already exists")

	case errors.Is(err, objectservice.ErrObjectSizeMismatch):
		writeError(w, http.StatusUnprocessableEntity, "object size mismatch")

	case errors.Is(err, objectservice.ErrStorageNodeOffline),
		errors.Is(err, objectservice.ErrStorageNodeUnavailable):
		writeError(w, http.StatusServiceUnavailable, "storage node unavailable")

	case errors.Is(err, objectservice.ErrStorageNodeBadResponse),
		errors.Is(err, objectservice.ErrObjectMetadataMismatch):
		writeError(w, http.StatusBadGateway, "storage node returned an invalid response")

	default:
		writeError(w, http.StatusInternalServerError, "internal server error")
	}
}
func (c *ObjectController) Upload(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")

	if r.ContentLength < 0 {
		writeError(w, http.StatusLengthRequired, "content length is required")
		return
	}

	metadata := storage.ObjectMetadata{
		Filename:    r.Header.Get("X-Filename"),
		ContentType: r.Header.Get("Content-Type"),
	}

	info, err := c.objects.Upload(
		r.Context(),
		key,
		r.ContentLength,
		metadata,
		r.Body,
	)
	if err != nil {
		writeObjectError(w, err)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(info)
}

func setObjectHeaders(w http.ResponseWriter, info storage.ObjectInfo) {
	if info.ContentType != "" {
		w.Header().Set("Content-Type", info.ContentType)
	}

	if info.Size >= 0 {
		w.Header().Set("Content-Length", strconv.FormatInt(info.Size, 10))
	}

	if info.Filename != "" {
		disposition := mime.FormatMediaType("attachment", map[string]string{
			"filename": info.Filename,
		})
		if disposition != "" {
			w.Header().Set("Content-Disposition", disposition)
		}
	}

	if info.Checksum != "" {
		w.Header().Set("X-Checksum-SHA256", info.Checksum)
	}

	if !info.LastModified.IsZero() {
		w.Header().Set(
			"Last-Modified",
			info.LastModified.UTC().Format(http.TimeFormat),
		)
	}
}

func copyRangeResponseHeaders(
	dst http.Header,
	src http.Header,
) {
	allowed := []string{
		"Accept-Ranges",
		"Content-Range",
		"Content-Length",
		"Content-Type",
		"Content-Disposition",
		"Last-Modified",
		"ETag",
		"X-Checksum-SHA256",
	}

	for _, name := range allowed {
		values := src.Values(name)
		if len(values) == 0 {
			continue
		}

		dst.Del(name)
		for _, value := range values {
			dst.Add(name, value)
		}
	}
}

func (c *ObjectController) Download(
	w http.ResponseWriter,
	r *http.Request,
) {
	key := r.PathValue("key")

	rangeHeader := r.Header.Get("Range")
	if rangeHeader != "" {
		rangeService, ok := c.objects.(objectservice.RangeDownloadService)
		if !ok {
			writeError(
				w,
				http.StatusNotImplemented,
				"range downloads are not supported",
			)
			return
		}

		result, err := rangeService.DownloadRange(
			r.Context(),
			key,
			rangeHeader,
			r.Header.Get("If-Range"),
		)
		if err != nil {
			writeObjectError(w, err)
			return
		}

		if result.Body == nil {
			writeError(
				w,
				http.StatusBadGateway,
				"storage node returned an invalid response",
			)
			return
		}
		defer result.Body.Close()

		if result.StatusCode != http.StatusOK &&
			result.StatusCode != http.StatusPartialContent &&
			result.StatusCode != http.StatusRequestedRangeNotSatisfiable {
			writeError(
				w,
				http.StatusBadGateway,
				"storage node returned an invalid status",
			)
			return
		}

		copyRangeResponseHeaders(w.Header(), result.Header)

		w.WriteHeader(result.StatusCode)
		_, _ = io.Copy(w, result.Body)
		return
	}

	reader, info, err := c.objects.Download(r.Context(), key)
	if err != nil {
		writeObjectError(w, err)
		return
	}
	defer reader.Close()

	setObjectHeaders(w, info)
	w.WriteHeader(http.StatusOK)

	_, _ = io.Copy(w, reader)
}

func (c *ObjectController) Stat(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")

	info, err := c.objects.Stat(r.Context(), key)
	if err != nil {
		writeObjectError(w, err)
		return
	}

	setObjectHeaders(w, info)
	w.WriteHeader(http.StatusOK)
}

func (c *ObjectController) Delete(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")

	if err := c.objects.Delete(r.Context(), key); err != nil {
		writeObjectError(w, err)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}
