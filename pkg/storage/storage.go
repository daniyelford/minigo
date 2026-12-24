package storage

import (
	"context"
	"io"
	"time"
)

type ObjectInfo struct {
	Key          string    `json:"key"`
	Filename     string    `json:"filename"`
	ContentType  string    `json:"content_type"`
	Size         int64     `json:"size"`
	Checksum     string    `json:"checksum"`
	LastModified time.Time `json:"last_modified"`
}
type ObjectMetadata struct {
	Filename    string `json:"filename"`
	ContentType string `json:"content_type"`
	UploadID    string `json:"upload_id,omitempty"`
}
type Engine interface {
	Put(
		ctx context.Context,
		key string,
		metadata ObjectMetadata,
		source io.Reader,
	) (ObjectInfo, error)

	Get(
		ctx context.Context,
		key string,
	) (io.ReadCloser, ObjectInfo, error)

	Delete(
		ctx context.Context,
		key string,
	) error

	DeleteIfUploadID(
		ctx context.Context,
		key string,
		uploadID string,
	) error

	Stat(
		ctx context.Context,
		key string,
	) (ObjectInfo, error)
}
