package storage

import "errors"

var (
	ErrUploadIDMismatch      = errors.New("upload ID does not match object metadata")
	ErrInvalidUploadID       = errors.New("invalid upload ID")
	ErrCorruptMetadata       = errors.New("object metadata is missing or corrupted")
	ErrInvalidKey            = errors.New("invalid object key")
	ErrObjectNotFound        = errors.New("object not found")
	ErrObjectAlreadyExists   = errors.New("object already exists")
	ErrInvalidEngine         = errors.New("invalid storage engine")
	ErrObjectDeletionPending = errors.New("object deletion is pending recovery")
	ErrInvalidObjectFile     = errors.New("object path is not a regular file")
)
