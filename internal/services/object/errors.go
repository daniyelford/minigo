package object

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
)

var (
	ErrObjectMetadataMismatch = errors.New("storage node metadata does not match catalog")
	ErrInvalidObjectService   = errors.New("object service dependencies are invalid")
	ErrInvalidUpload          = errors.New("object upload request is invalid")
	ErrObjectSizeMismatch     = errors.New("uploaded object size does not match expected size")
	ErrStorageNodeOffline     = errors.New("storage node is offline")
	ErrStorageNodeBadResponse = errors.New("storage node returned an unexpected response")
	ErrInvalidPlacement       = errors.New("storage placement is invalid")
	ErrStorageNodeUnavailable = errors.New("storage node is unavailable")
	ErrStorageNodeTimeout     = errors.New("storage node request timed out")
)

// NodeHTTPError represents an unsuccessful HTTP response from a storage node.
// The status code is preserved so ObjectService can interpret it in context.
type NodeHTTPError struct {
	Operation  string
	StatusCode int
}

func (e *NodeHTTPError) Error() string {
	if e == nil {
		return "storage node returned an HTTP error"
	}

	return fmt.Sprintf(
		"storage node %s failed: HTTP %d",
		e.Operation,
		e.StatusCode,
	)
}

// classifyNodeError marks HTTP errors returned by a storage node as
// unexpected backend responses. The original error remains discoverable.
func classifyNodeError(err error) error {
	if err == nil {
		return nil
	}

	if _, ok := errors.AsType[*NodeHTTPError](err); ok {
		return errors.Join(ErrStorageNodeBadResponse, err)
	}

	// Preserve request cancellation and deadline errors.
	if errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) {
		return err
	}

	// HTTP client transport errors are wrapped in url.Error.
	if _, ok := errors.AsType[*url.Error](err); ok {
		var networkErr net.Error
		if errors.As(err, &networkErr) && networkErr.Timeout() {
			return errors.Join(ErrStorageNodeTimeout, err)
		}

		return errors.Join(ErrStorageNodeUnavailable, err)
	}

	return err
}
