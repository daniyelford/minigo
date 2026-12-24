package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	corecoordinator "minigo/internal/coordinator"
	"minigo/internal/internalErrors"
	"minigo/pkg/storage"
)

func newObjectTestClient(
	t *testing.T,
	handler http.Handler,
) *Client {
	t.Helper()

	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatalf("NewClient() error = %v", err)
	}

	return client
}

func TestObjectCatalogPreservesObjectKey(t *testing.T) {
	keys := []string{
		"files/%2F/literal.txt",
		"فایل/گزارش.pdf",
		"audio/calls/2026/file.wav",
		"files/100%/recording.wav",
		"files/question?answer.wav",
		"files/archive#1.wav",
	}

	for _, expectedKey := range keys {
		t.Run(expectedKey, func(t *testing.T) {
			client := newObjectTestClient(
				t,
				http.HandlerFunc(func(
					w http.ResponseWriter,
					r *http.Request,
				) {
					const prefix = "/internal/objects/"

					escapedPath := r.URL.EscapedPath()
					if len(escapedPath) < len(prefix) ||
						escapedPath[:len(prefix)] != prefix {
						t.Fatalf("unexpected path: %q", escapedPath)
					}

					decodedKey, err := url.PathUnescape(
						escapedPath[len(prefix):],
					)
					if err != nil {
						t.Fatalf("PathUnescape() error = %v", err)
					}

					if decodedKey != expectedKey {
						t.Errorf(
							"decoded key = %q, want %q",
							decodedKey,
							expectedKey,
						)
					}

					if r.Method != http.MethodGet {
						t.Errorf(
							"method = %q, want GET",
							r.Method,
						)
					}

					record := corecoordinator.ObjectRecord{
						Info: storage.ObjectInfo{
							Key: expectedKey,
						},
						NodeID: "node-1",
					}

					w.Header().Set(
						"Content-Type",
						"application/json",
					)

					if err := json.NewEncoder(w).Encode(record); err != nil {
						t.Errorf("Encode() error = %v", err)
					}
				}),
			)

			record, err := client.Get(context.Background(), expectedKey)
			if err != nil {
				t.Fatalf("Get() error = %v", err)
			}

			if record.Info.Key != expectedKey {
				t.Errorf(
					"record key = %q, want %q",
					record.Info.Key,
					expectedKey,
				)
			}
		})
	}
}

func TestObjectCatalogStoreIfAbsentSetsHeader(t *testing.T) {
	client := newObjectTestClient(
		t,
		http.HandlerFunc(func(
			w http.ResponseWriter,
			r *http.Request,
		) {
			if r.Method != http.MethodPut {
				t.Errorf("method = %q, want PUT", r.Method)
			}

			if got := r.Header.Get("If-None-Match"); got != "*" {
				t.Errorf("If-None-Match = %q, want *", got)
			}

			w.WriteHeader(http.StatusCreated)
		}),
	)

	record := corecoordinator.ObjectRecord{
		Info: storage.ObjectInfo{
			Key: "audio/calls/test.wav",
		},
		NodeID: "node-1",
	}

	if err := client.StoreIfAbsent(context.Background(), record.Info.Key, record); err != nil {
		t.Fatalf("StoreIfAbsent() error = %v", err)
	}
}

func TestObjectCatalogMapsHTTPErrors(t *testing.T) {
	tests := []struct {
		name       string
		statusCode int
		operation  func(*Client) error
		want       error
	}{
		{
			name:       "get not found",
			statusCode: http.StatusNotFound,
			operation: func(c *Client) error {
				_, err := c.Get(context.Background(), "missing")
				return err
			},
			want: internalErrors.ErrObjectRecordNotFound,
		},
		{
			name:       "store invalid",
			statusCode: http.StatusBadRequest,
			operation: func(c *Client) error {
				return c.Store(context.Background(), "invalid", corecoordinator.ObjectRecord{})
			},
			want: internalErrors.ErrObjectRecordInvalid,
		},
		{
			name:       "store if absent conflict",
			statusCode: http.StatusConflict,
			operation: func(c *Client) error {
				return c.StoreIfAbsent(
					context.Background(),
					"existing",
					corecoordinator.ObjectRecord{},
				)
			},
			want: internalErrors.ErrObjectRecordAlreadyExists,
		},
		{
			name:       "delete not found",
			statusCode: http.StatusNotFound,
			operation: func(c *Client) error {
				return c.Delete(context.Background(), "missing")
			},
			want: internalErrors.ErrObjectRecordNotFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := newObjectTestClient(
				t,
				http.HandlerFunc(func(
					w http.ResponseWriter,
					r *http.Request,
				) {
					http.Error(
						w,
						fmt.Sprintf("test error: %s", tt.name),
						tt.statusCode,
					)
				}),
			)

			err := tt.operation(client)
			if !errors.Is(err, tt.want) {
				t.Errorf(
					"error = %v, want errors.Is(_, %v)",
					err,
					tt.want,
				)
			}
		})
	}
}
func TestObjectCatalogRejectsInvalidKeysBeforeRequest(t *testing.T) {
	requestReceived := false

	client := newObjectTestClient(
		t,
		http.HandlerFunc(func(
			w http.ResponseWriter,
			r *http.Request,
		) {
			requestReceived = true
			w.WriteHeader(http.StatusOK)
		}),
	)

	operations := []struct {
		name string
		run  func(string) error
	}{
		{
			name: "get",
			run: func(key string) error {
				_, err := client.Get(context.Background(), key)
				return err
			},
		},
		{
			name: "store",
			run: func(key string) error {
				return client.Store(
					context.Background(),
					key,
					corecoordinator.ObjectRecord{},
				)
			},
		},
		{
			name: "store if absent",
			run: func(key string) error {
				return client.StoreIfAbsent(
					context.Background(),
					key,
					corecoordinator.ObjectRecord{},
				)
			},
		},
		{
			name: "delete",
			run: func(key string) error {
				return client.Delete(context.Background(), key)
			},
		},
	}

	for _, operation := range operations {
		t.Run(operation.name, func(t *testing.T) {
			err := operation.run("../secret.txt")

			if !errors.Is(err, internalErrors.ErrObjectRecordInvalid) {
				t.Fatalf(
					"expected ErrObjectRecordInvalid, got %v",
					err,
				)
			}

			if requestReceived {
				t.Fatal("invalid key must not reach the HTTP server")
			}
		})
	}
}

func TestObjectCatalogMarkDeleting(t *testing.T) {
	key := "documents/my report.pdf"
	expected := corecoordinator.ObjectRecord{
		Info:   storage.ObjectInfo{Key: key, Size: 1024},
		NodeID: "node-1",
		Status: corecoordinator.ObjectStatusActive,
	}

	client := newObjectTestClient(t, http.HandlerFunc(func(
		w http.ResponseWriter,
		r *http.Request,
	) {
		if r.Method != http.MethodPost {
			t.Errorf("method = %q, want POST", r.Method)
		}
		if r.URL.Path != "/internal/object-deletions/"+key+"/mark" {
			t.Errorf("path = %q", r.URL.Path)
		}

		var got corecoordinator.ObjectRecord
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Fatalf("Decode() error = %v", err)
		}
		if got.Info.Key != expected.Info.Key || got.NodeID != expected.NodeID {
			t.Errorf("body = %+v, want %+v", got, expected)
		}

		w.WriteHeader(http.StatusNoContent)
	}))

	if err := client.MarkDeleting(context.Background(), key, expected); err != nil {
		t.Fatalf("MarkDeleting() error = %v", err)
	}
}

func TestObjectCatalogDeleteIfMatch(t *testing.T) {
	key := "documents/my report.pdf"
	expected := corecoordinator.ObjectRecord{
		Info:   storage.ObjectInfo{Key: key, Size: 1024},
		NodeID: "node-1",
		Status: corecoordinator.ObjectStatusDeleting,
	}

	client := newObjectTestClient(t, http.HandlerFunc(func(
		w http.ResponseWriter,
		r *http.Request,
	) {
		if r.Method != http.MethodPost {
			t.Errorf("method = %q, want POST", r.Method)
		}
		if r.URL.Path != "/internal/object-deletions/"+key+"/commit" {
			t.Errorf("path = %q", r.URL.Path)
		}

		var got corecoordinator.ObjectRecord
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Fatalf("Decode() error = %v", err)
		}
		if got.Info.Key != expected.Info.Key || got.NodeID != expected.NodeID ||
			got.Status != expected.Status {
			t.Errorf("body = %+v, want %+v", got, expected)
		}

		w.WriteHeader(http.StatusNoContent)
	}))

	if err := client.DeleteIfMatch(context.Background(), key, expected); err != nil {
		t.Fatalf("DeleteIfMatch() error = %v", err)
	}
}

func TestObjectCatalogListDeleting(t *testing.T) {
	expected := []corecoordinator.ObjectRecord{
		{
			Info:   storage.ObjectInfo{Key: "documents/a.pdf"},
			NodeID: "node-1",
			Status: corecoordinator.ObjectStatusDeleting,
		},
		{
			Info:   storage.ObjectInfo{Key: "documents/b.pdf"},
			NodeID: "node-2",
			Status: corecoordinator.ObjectStatusDeleting,
		},
	}

	client := newObjectTestClient(t, http.HandlerFunc(func(
		w http.ResponseWriter,
		r *http.Request,
	) {
		if r.Method != http.MethodGet {
			t.Errorf("method = %q, want GET", r.Method)
		}
		if r.URL.Path != "/internal/object-deletions" {
			t.Errorf("path = %q", r.URL.Path)
		}

		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(expected); err != nil {
			t.Fatalf("Encode() error = %v", err)
		}
	}))

	got, err := client.ListDeleting(context.Background())
	if err != nil {
		t.Fatalf("ListDeleting() error = %v", err)
	}
	if len(got) != len(expected) {
		t.Fatalf("len(records) = %d, want %d", len(got), len(expected))
	}
	for i := range expected {
		if got[i].Info.Key != expected[i].Info.Key ||
			got[i].NodeID != expected[i].NodeID ||
			got[i].Status != expected[i].Status {
			t.Errorf("records[%d] = %+v, want %+v", i, got[i], expected[i])
		}
	}
}

func TestObjectCatalogListDeletingEmpty(t *testing.T) {
	client := newObjectTestClient(t, http.HandlerFunc(func(
		w http.ResponseWriter,
		r *http.Request,
	) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("[]"))
	}))

	got, err := client.ListDeleting(context.Background())
	if err != nil {
		t.Fatalf("ListDeleting() error = %v", err)
	}
	if got == nil {
		t.Fatal("ListDeleting() returned nil slice, want empty slice")
	}
	if len(got) != 0 {
		t.Fatalf("len(records) = %d, want 0", len(got))
	}
}

func TestObjectCatalogDeletionMethodsMapHTTPErrors(t *testing.T) {
	tests := []struct {
		name       string
		statusCode int
		operation  func(*Client) error
		want       error
	}{
		{
			name:       "mark not found",
			statusCode: http.StatusNotFound,
			operation: func(c *Client) error {
				return c.MarkDeleting(
					context.Background(),
					"documents/a.pdf",
					corecoordinator.ObjectRecord{},
				)
			},
			want: internalErrors.ErrObjectRecordNotFound,
		},
		{
			name:       "mark conflict",
			statusCode: http.StatusConflict,
			operation: func(c *Client) error {
				return c.MarkDeleting(
					context.Background(),
					"documents/a.pdf",
					corecoordinator.ObjectRecord{},
				)
			},
			want: internalErrors.ErrObjectRecordConflict,
		},
		{
			name:       "mark invalid",
			statusCode: http.StatusBadRequest,
			operation: func(c *Client) error {
				return c.MarkDeleting(
					context.Background(),
					"documents/a.pdf",
					corecoordinator.ObjectRecord{},
				)
			},
			want: internalErrors.ErrObjectRecordInvalid,
		},
		{
			name:       "commit not found",
			statusCode: http.StatusNotFound,
			operation: func(c *Client) error {
				return c.DeleteIfMatch(
					context.Background(),
					"documents/a.pdf",
					corecoordinator.ObjectRecord{},
				)
			},
			want: internalErrors.ErrObjectRecordNotFound,
		},
		{
			name:       "commit conflict",
			statusCode: http.StatusConflict,
			operation: func(c *Client) error {
				return c.DeleteIfMatch(
					context.Background(),
					"documents/a.pdf",
					corecoordinator.ObjectRecord{},
				)
			},
			want: internalErrors.ErrObjectRecordConflict,
		},
		{
			name:       "commit invalid",
			statusCode: http.StatusBadRequest,
			operation: func(c *Client) error {
				return c.DeleteIfMatch(
					context.Background(),
					"documents/a.pdf",
					corecoordinator.ObjectRecord{},
				)
			},
			want: internalErrors.ErrObjectRecordInvalid,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := newObjectTestClient(
				t,
				http.HandlerFunc(func(
					w http.ResponseWriter,
					r *http.Request,
				) {
					http.Error(
						w,
						"test error",
						tt.statusCode,
					)
				}),
			)

			err := tt.operation(client)
			if !errors.Is(err, tt.want) {
				t.Fatalf(
					"error = %v, want errors.Is(_, %v)",
					err,
					tt.want,
				)
			}
		})
	}
}

func TestObjectCatalogDeletionMethodsRejectInvalidKeysBeforeRequest(t *testing.T) {
	requestReceived := false

	client := newObjectTestClient(
		t,
		http.HandlerFunc(func(
			w http.ResponseWriter,
			r *http.Request,
		) {
			requestReceived = true
			w.WriteHeader(http.StatusNoContent)
		}),
	)

	operations := []struct {
		name string
		run  func(string) error
	}{
		{
			name: "mark deleting",
			run: func(key string) error {
				return client.MarkDeleting(
					context.Background(),
					key,
					corecoordinator.ObjectRecord{},
				)
			},
		},
		{
			name: "delete if match",
			run: func(key string) error {
				return client.DeleteIfMatch(
					context.Background(),
					key,
					corecoordinator.ObjectRecord{},
				)
			},
		},
	}

	for _, operation := range operations {
		t.Run(operation.name, func(t *testing.T) {
			requestReceived = false

			err := operation.run("../secret.txt")
			if !errors.Is(err, internalErrors.ErrObjectRecordInvalid) {
				t.Fatalf(
					"expected ErrObjectRecordInvalid, got %v",
					err,
				)
			}

			if requestReceived {
				t.Fatal("invalid key must not reach the HTTP server")
			}
		})
	}
}
