package object

import (
	"context"
	"io"
	"net/http"

	"minigo/internal/coordinator"
	"minigo/pkg/storage"
)

// StorageNodeClient communicates with Storage Nodes over HTTP.
type StorageNodeClient interface {
	// Put uploads an object to the specified storage node.
	Put(
		ctx context.Context,
		node coordinator.Node,
		key string,
		metadata storage.ObjectMetadata,
		source io.Reader,
	) (storage.ObjectInfo, error)

	// Get downloads an object from the specified storage node.
	Get(
		ctx context.Context,
		node coordinator.Node,
		key string,
	) (io.ReadCloser, storage.ObjectInfo, error)

	// Stat retrieves object metadata from the specified storage node.
	Stat(
		ctx context.Context,
		node coordinator.Node,
		key string,
	) (storage.ObjectInfo, error)

	// Delete removes an object from the specified storage node.
	Delete(
		ctx context.Context,
		node coordinator.Node,
		key string,
	) error
	// DeleteIfUploadID removes an object only if the upload ID matches.
	DeleteIfUploadID(
		ctx context.Context,
		node coordinator.Node,
		key string,
		uploadID string,
	) error
}

// NodeDownloadResponse contains a storage node download response.
type NodeDownloadResponse struct {
	Body       io.ReadCloser
	Info       storage.ObjectInfo
	StatusCode int
	Header     http.Header
}

// RangeStorageNodeClient is an optional interface for range downloads.
type RangeStorageNodeClient interface {
	GetRange(
		ctx context.Context,
		node coordinator.Node,
		key string,
		rangeHeader string,
		ifRange string,
	) (NodeDownloadResponse, error)
}
