package disk

import (
	"context"
	"io"
	"os"
	"sync"
	"time"
)

type contextReadCloser struct {
	ctx       context.Context
	file      *os.File
	engine    *Engine
	closeOnce sync.Once
	closeErr  error
}
type objectMetadata struct {
	Version      int       `json:"version"`
	Key          string    `json:"key"`
	Filename     string    `json:"filename"`
	ContentType  string    `json:"content_type"`
	Size         int64     `json:"size"`
	Checksum     string    `json:"checksum"`
	LastModified time.Time `json:"last_modified"`
	UploadID     string    `json:"upload_id,omitempty"`
}
type contextReader struct {
	ctx context.Context
	src io.Reader
}

func (r *contextReadCloser) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}

	return r.file.Read(p)
}

func (r *contextReadCloser) Seek(offset int64, whence int) (int64, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}

	return r.file.Seek(offset, whence)
}

func (r *contextReadCloser) Close() error {
	r.closeOnce.Do(func() {
		r.closeErr = r.file.Close()
		r.engine.endOperation()
	})

	return r.closeErr
}
