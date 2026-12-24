package object

import (
	"context"
	"io"
	"net/http"

	"minigo/pkg/storage"
)

// Service defines object storage operations.
type Service interface {
	Upload(
		ctx context.Context,
		key string,
		size int64,
		metadata storage.ObjectMetadata,
		source io.Reader,
	) (storage.ObjectInfo, error)

	Download(
		ctx context.Context,
		key string,
	) (io.ReadCloser, storage.ObjectInfo, error)

	Delete(
		ctx context.Context,
		key string,
	) error

	Stat(
		ctx context.Context,
		key string,
	) (storage.ObjectInfo, error)
}

type RangeDownloadResponse struct {
	Body       io.ReadCloser
	Info       storage.ObjectInfo
	StatusCode int
	Header     http.Header
}

// RangeDownloadService is an optional capability for HTTP range downloads.
type RangeDownloadService interface {
	DownloadRange(
		ctx context.Context,
		key string,
		rangeHeader string,
		ifRange string,
	) (RangeDownloadResponse, error)
}
