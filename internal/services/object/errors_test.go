package object

import (
	"context"
	"errors"
	"net"
	"net/url"
	"testing"
)

func TestNodeHTTPError(t *testing.T) {
	err := &NodeHTTPError{
		Operation:  "download",
		StatusCode: 404,
	}

	if err.Error() != "storage node download failed: HTTP 404" {
		t.Fatalf("unexpected error message: %q", err.Error())
	}

	var target *NodeHTTPError
	if !errors.As(err, &target) {
		t.Fatal("expected errors.As to identify NodeHTTPError")
	}

	if target.StatusCode != 404 {
		t.Fatalf("expected status 404, got %d", target.StatusCode)
	}

	if target.Operation != "download" {
		t.Fatalf("expected operation download, got %q", target.Operation)
	}
}

func TestNodeHTTPErrorNilReceiver(t *testing.T) {
	var err *NodeHTTPError

	if got := err.Error(); got != "storage node returned an HTTP error" {
		t.Fatalf("unexpected nil receiver message: %q", got)
	}
}

func TestClassifyNodeError(t *testing.T) {
	connectionErr := &url.Error{
		Op:  "Put",
		URL: "http://storage-node/objects/file.txt",
		Err: errors.New("connection refused"),
	}

	timeoutErr := &url.Error{
		Op:  "Get",
		URL: "http://storage-node/objects/file.txt",
		Err: &net.DNSError{
			Err:       "i/o timeout",
			IsTimeout: true,
		},
	}

	httpErr := &NodeHTTPError{
		Operation:  "download",
		StatusCode: 404,
	}

	tests := []struct {
		name      string
		err       error
		wantClass error
	}{
		{
			name:      "connection unavailable",
			err:       connectionErr,
			wantClass: ErrStorageNodeUnavailable,
		},
		{
			name:      "network timeout",
			err:       timeoutErr,
			wantClass: ErrStorageNodeTimeout,
		},
		{
			name:      "unexpected HTTP response",
			err:       httpErr,
			wantClass: ErrStorageNodeBadResponse,
		},
		{
			name:      "request canceled",
			err:       context.Canceled,
			wantClass: context.Canceled,
		},
		{
			name:      "request deadline exceeded",
			err:       context.DeadlineExceeded,
			wantClass: context.DeadlineExceeded,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := classifyNodeError(tt.err)

			if !errors.Is(got, tt.wantClass) {
				t.Fatalf(
					"expected error class %v, got %v",
					tt.wantClass,
					got,
				)
			}

			if !errors.Is(got, tt.err) {
				t.Fatalf(
					"original error was not preserved: got %v, original %v",
					got,
					tt.err,
				)
			}
		})
	}
}
