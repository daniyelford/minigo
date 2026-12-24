package coordinator

import (
	"context"
	"errors"
	"net/http"

	corecoordinator "minigo/internal/coordinator"
	"minigo/internal/internalErrors"
	"minigo/pkg/storage"
)

var _ interface {
	Get(ctx context.Context, key string) (corecoordinator.ObjectRecord, error)
	Store(ctx context.Context, key string, record corecoordinator.ObjectRecord) error
	Delete(ctx context.Context, key string) error
	StoreIfAbsent(ctx context.Context, key string, record corecoordinator.ObjectRecord) error
	MarkDeleting(
		ctx context.Context,
		key string,
		expected corecoordinator.ObjectRecord,
	) error

	DeleteIfMatch(
		ctx context.Context,
		key string,
		expected corecoordinator.ObjectRecord,
	) error

	ListDeleting(
		ctx context.Context,
	) ([]corecoordinator.ObjectRecord, error)
} = (*Client)(nil)

func objectRecordPath(key string) (string, error) {
	if err := storage.ValidateKey(key); err != nil {
		return "", internalErrors.ErrObjectRecordInvalid
	}

	return "internal/objects/" + key, nil
}
func objectDeletionPath(key, action string) (string, error) {
	if err := storage.ValidateKey(key); err != nil {
		return "", internalErrors.ErrObjectRecordInvalid
	}

	if action != "mark" && action != "commit" {
		return "", internalErrors.ErrObjectRecordInvalid
	}

	return "internal/object-deletions/" + key + "/" + action, nil
}

// Get retrieves an object record from the Coordinator catalog.
func (c *Client) Get(
	ctx context.Context,
	key string,
) (corecoordinator.ObjectRecord, error) {
	path, err := objectRecordPath(key)
	if err != nil {
		return corecoordinator.ObjectRecord{}, err
	}

	var record corecoordinator.ObjectRecord

	err = c.do(
		ctx,
		http.MethodGet,
		path,
		nil,
		nil,
		&record,
	)
	if err != nil {
		var httpErr *HTTPError
		if errors.As(err, &httpErr) {
			switch httpErr.StatusCode {
			case http.StatusNotFound:
				return corecoordinator.ObjectRecord{}, internalErrors.ErrObjectRecordNotFound
			case http.StatusBadRequest:
				return corecoordinator.ObjectRecord{}, internalErrors.ErrObjectRecordInvalid
			}
		}

		return corecoordinator.ObjectRecord{}, err
	}

	return record, nil
}

// Store creates or updates an object record.
func (c *Client) Store(
	ctx context.Context,
	key string,
	record corecoordinator.ObjectRecord,
) error {
	path, err := objectRecordPath(key)
	if err != nil {
		return err
	}

	err = c.do(
		ctx,
		http.MethodPut,
		path,
		record,
		nil,
		nil,
	)
	if err != nil {
		var httpErr *HTTPError
		if errors.As(err, &httpErr) &&
			httpErr.StatusCode == http.StatusBadRequest {
			return internalErrors.ErrObjectRecordInvalid
		}

		return err
	}

	return nil
}

// StoreIfAbsent creates an object record only if its key does not exist.
func (c *Client) StoreIfAbsent(
	ctx context.Context,
	key string,
	record corecoordinator.ObjectRecord,
) error {
	path, err := objectRecordPath(key)
	if err != nil {
		return err
	}

	headers := make(http.Header)
	headers.Set("If-None-Match", "*")

	err = c.do(
		ctx,
		http.MethodPut,
		path,
		record,
		headers,
		nil,
	)
	if err != nil {
		var httpErr *HTTPError
		if errors.As(err, &httpErr) {
			switch httpErr.StatusCode {
			case http.StatusConflict:
				return internalErrors.ErrObjectRecordAlreadyExists
			case http.StatusBadRequest:
				return internalErrors.ErrObjectRecordInvalid
			}
		}

		return err
	}

	return nil
}

// Delete removes an object record from the Coordinator catalog.
func (c *Client) Delete(
	ctx context.Context,
	key string,
) error {
	path, err := objectRecordPath(key)
	if err != nil {
		return err
	}

	err = c.do(
		ctx,
		http.MethodDelete,
		path,
		nil,
		nil,
		nil,
	)
	if err != nil {
		var httpErr *HTTPError
		if errors.As(err, &httpErr) &&
			httpErr.StatusCode == http.StatusNotFound {
			return internalErrors.ErrObjectRecordNotFound
		}

		return err
	}

	return nil
}

// MarkDeleting marks an object record as deleting.
func (c *Client) MarkDeleting(
	ctx context.Context,
	key string,
	expected corecoordinator.ObjectRecord,
) error {
	path, err := objectDeletionPath(key, "mark")
	if err != nil {
		return err
	}

	err = c.do(
		ctx,
		http.MethodPost,
		path,
		expected,
		nil,
		nil,
	)
	if err != nil {
		var httpErr *HTTPError
		if errors.As(err, &httpErr) {
			switch httpErr.StatusCode {
			case http.StatusNotFound:
				return internalErrors.ErrObjectRecordNotFound
			case http.StatusConflict:
				return internalErrors.ErrObjectRecordConflict
			case http.StatusBadRequest:
				return internalErrors.ErrObjectRecordInvalid
			}
		}

		return err
	}

	return nil
}

// DeleteIfMatch commits deletion of a matching deleting record.
func (c *Client) DeleteIfMatch(
	ctx context.Context,
	key string,
	expected corecoordinator.ObjectRecord,
) error {
	path, err := objectDeletionPath(key, "commit")
	if err != nil {
		return err
	}

	err = c.do(
		ctx,
		http.MethodPost,
		path,
		expected,
		nil,
		nil,
	)
	if err != nil {
		var httpErr *HTTPError
		if errors.As(err, &httpErr) {
			switch httpErr.StatusCode {
			case http.StatusNotFound:
				return internalErrors.ErrObjectRecordNotFound
			case http.StatusConflict:
				return internalErrors.ErrObjectRecordConflict
			case http.StatusBadRequest:
				return internalErrors.ErrObjectRecordInvalid
			}
		}

		return err
	}

	return nil
}

// ListDeleting retrieves all object records marked as deleting.
func (c *Client) ListDeleting(
	ctx context.Context,
) ([]corecoordinator.ObjectRecord, error) {
	var records []corecoordinator.ObjectRecord

	err := c.do(
		ctx,
		http.MethodGet,
		"internal/object-deletions",
		nil,
		nil,
		&records,
	)
	if err != nil {
		return nil, err
	}

	if records == nil {
		records = make([]corecoordinator.ObjectRecord, 0)
	}

	return records, nil
}
