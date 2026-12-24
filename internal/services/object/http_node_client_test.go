package object

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"minigo/internal/coordinator"
	"minigo/internal/disk"
	"minigo/internal/node"
	"minigo/pkg/storage"
)

func requireNodeHTTPError(
	t *testing.T,
	err error,
	operation string,
	statusCode int,
) {
	t.Helper()

	if err == nil {
		t.Fatal("expected NodeHTTPError, got nil")
	}

	var nodeErr *NodeHTTPError
	if !errors.As(err, &nodeErr) {
		t.Fatalf("expected *NodeHTTPError, got %T: %v", err, err)
	}

	if nodeErr.Operation != operation {
		t.Errorf(
			"unexpected operation: got %q, want %q",
			nodeErr.Operation,
			operation,
		)
	}

	if nodeErr.StatusCode != statusCode {
		t.Errorf(
			"unexpected status code: got %d, want %d",
			nodeErr.StatusCode,
			statusCode,
		)
	}
}
func TestBuildNodeObjectURL(t *testing.T) {
	tests := []struct {
		name    string
		address string
		key     string
		want    string
		wantErr bool
	}{
		{
			name:    "simple key",
			address: "http://localhost:19001",
			key:     "report.pdf",
			want:    "http://localhost:19001/objects/report.pdf",
		},
		{
			name:    "nested key",
			address: "http://localhost:19001/",
			key:     "documents/report.pdf",
			want:    "http://localhost:19001/objects/documents%2Freport.pdf",
		},
		{
			name:    "unicode key",
			address: "http://localhost:19001",
			key:     "فایل/گزارش.pdf",
			want:    "http://localhost:19001/objects/%D9%81%D8%A7%DB%8C%D9%84%2F%DA%AF%D8%B2%D8%A7%D8%B1%D8%B4.pdf",
		},
		{
			name:    "base path",
			address: "http://localhost:19001/internal/",
			key:     "folder/file.txt",
			want:    "http://localhost:19001/internal/objects/folder%2Ffile.txt",
		},
		{
			name:    "invalid scheme",
			address: "ftp://localhost:19001",
			key:     "file.txt",
			wantErr: true,
		},
		{
			name:    "invalid key",
			address: "http://localhost:19001",
			key:     "",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := buildNodeObjectURL(
				coordinator.Node{Address: tt.address},
				tt.key,
			)

			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if got != tt.want {
				t.Fatalf("URL mismatch:\n got: %s\nwant: %s", got, tt.want)
			}

			parsed, err := url.Parse(got)
			if err != nil {
				t.Fatalf("parse generated URL: %v", err)
			}

			if parsed.EscapedPath() == "" {
				t.Fatal("generated URL has empty escaped path")
			}
		})
	}
}
func TestHTTPStorageNodeClientPut(t *testing.T) {
	const (
		objectKey   = "documents/گزارش.pdf"
		filename    = "گزارش.pdf"
		contentType = "application/pdf"
		body        = "test file content"
		uploadID    = "reservation-test-123"
	)

	checksum := fmt.Sprintf("%x", sha256.Sum256([]byte(body)))
	lastModified := time.Now().UTC().Truncate(time.Second)

	expectedInfo := storage.ObjectInfo{
		Key:          objectKey,
		Filename:     filename,
		ContentType:  contentType,
		Size:         int64(len(body)),
		Checksum:     checksum,
		LastModified: lastModified,
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			t.Errorf("unexpected method: got %s, want PUT", r.Method)
		}

		if r.URL.Path != "/objects/"+objectKey {
			t.Errorf("unexpected path: got %s", r.URL.Path)
		}

		if r.Header.Get("X-Object-Filename") != filename {
			t.Errorf("unexpected filename header: %s", r.Header.Get("X-Object-Filename"))
		}
		if got := r.Header.Get("X-Upload-ID"); got != uploadID {
			t.Errorf("unexpected upload ID header: got %q, want %q", got, uploadID)
		}
		if r.Header.Get("Content-Type") != contentType {
			t.Errorf("unexpected content type: %s", r.Header.Get("Content-Type"))
		}

		receivedBody, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
		}

		if string(receivedBody) != body {
			t.Errorf("unexpected body: got %q, want %q", receivedBody, body)
		}

		w.WriteHeader(http.StatusCreated)
		if err := json.NewEncoder(w).Encode(expectedInfo); err != nil {
			t.Errorf("encode response: %v", err)
		}
	}))
	defer server.Close()

	client := NewHTTPStorageNodeClient(server.Client())

	got, err := client.Put(
		context.Background(),
		coordinator.Node{Address: server.URL},
		objectKey,
		storage.ObjectMetadata{
			Filename:    filename,
			ContentType: contentType,
			UploadID:    uploadID,
		},
		strings.NewReader(body),
	)
	if err != nil {
		t.Fatalf("Put returned error: %v", err)
	}

	if got != expectedInfo {
		t.Fatalf("unexpected object info:\n got: %#v\nwant: %#v", got, expectedInfo)
	}
}
func TestHTTPStorageNodeClientPutRejectsInvalidStatus(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "object already exists", http.StatusConflict)
	}))
	defer server.Close()

	client := NewHTTPStorageNodeClient(server.Client())

	_, err := client.Put(
		context.Background(),
		coordinator.Node{Address: server.URL},
		"report.pdf",
		storage.ObjectMetadata{Filename: "report.pdf"},
		strings.NewReader("test"),
	)
	requireNodeHTTPError(t, err, "upload", http.StatusConflict)
}
func TestHTTPStorageNodeClientGet(t *testing.T) {
	const (
		objectKey   = "documents/گزارش.pdf"
		filename    = "گزارش.pdf"
		contentType = "application/pdf"
		body        = "downloaded file content"
	)

	checksum := fmt.Sprintf("%x", sha256.Sum256([]byte(body)))
	lastModified := time.Now().UTC().Truncate(time.Second)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("unexpected method: got %s, want GET", r.Method)
		}

		if r.URL.Path != "/objects/"+objectKey {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}

		w.Header().Set("Content-Type", contentType)
		w.Header().Set("X-Checksum-SHA256", checksum)
		w.Header().Set("Last-Modified", lastModified.Format(http.TimeFormat))
		w.Header().Set(
			"Content-Disposition",
			"attachment; filename*=UTF-8''"+url.PathEscape(filename),
		)
		w.Header().Set("Content-Length", fmt.Sprint(len(body)))

		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, body)
	}))
	defer server.Close()

	client := NewHTTPStorageNodeClient(server.Client())

	reader, info, err := client.Get(
		context.Background(),
		coordinator.Node{Address: server.URL},
		objectKey,
	)
	if err != nil {
		t.Fatalf("Get returned error: %v", err)
	}
	defer reader.Close()

	downloaded, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read downloaded body: %v", err)
	}

	if string(downloaded) != body {
		t.Fatalf("unexpected body: got %q, want %q", downloaded, body)
	}

	if info.Key != objectKey ||
		info.Filename != filename ||
		info.ContentType != contentType ||
		info.Size != int64(len(body)) ||
		info.Checksum != checksum ||
		!info.LastModified.Equal(lastModified) {
		t.Fatalf("unexpected object info: %#v", info)
	}
}
func TestHTTPStorageNodeClientGetRejectsInvalidStatus(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "object not found", http.StatusNotFound)
	}))
	defer server.Close()

	client := NewHTTPStorageNodeClient(server.Client())

	reader, _, err := client.Get(
		context.Background(),
		coordinator.Node{Address: server.URL},
		"missing.pdf",
	)

	requireNodeHTTPError(t, err, "download", http.StatusNotFound)

	if reader != nil {
		reader.Close()
		t.Fatal("expected nil reader on error")
	}
}
func TestHTTPStorageNodeClientStat(t *testing.T) {
	const (
		objectKey   = "documents/گزارش.pdf"
		filename    = "گزارش.pdf"
		contentType = "application/pdf"
	)

	checksum := fmt.Sprintf("%x", sha256.Sum256([]byte("test content")))
	lastModified := time.Now().UTC().Truncate(time.Second)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodHead {
			t.Errorf("unexpected method: got %s, want HEAD", r.Method)
		}

		if r.URL.Path != "/objects/"+objectKey {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}

		w.Header().Set("Content-Type", contentType)
		w.Header().Set("Content-Length", "12")
		w.Header().Set("X-Checksum-SHA256", checksum)
		w.Header().Set("Last-Modified", lastModified.Format(http.TimeFormat))
		w.Header().Set(
			"Content-Disposition",
			"attachment; filename*=UTF-8''"+url.PathEscape(filename),
		)

		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := NewHTTPStorageNodeClient(server.Client())

	info, err := client.Stat(
		context.Background(),
		coordinator.Node{Address: server.URL},
		objectKey,
	)
	if err != nil {
		t.Fatalf("Stat returned error: %v", err)
	}

	if info.Key != objectKey ||
		info.Filename != filename ||
		info.ContentType != contentType ||
		info.Size != 12 ||
		info.Checksum != checksum ||
		!info.LastModified.Equal(lastModified) {
		t.Fatalf("unexpected object info: %#v", info)
	}
}
func TestHTTPStorageNodeClientDelete(t *testing.T) {
	const objectKey = "documents/گزارش.pdf"

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			t.Errorf("unexpected method: got %s, want DELETE", r.Method)
		}

		if r.URL.Path != "/objects/"+objectKey {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}

		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	client := NewHTTPStorageNodeClient(server.Client())

	err := client.Delete(
		context.Background(),
		coordinator.Node{Address: server.URL},
		objectKey,
	)
	if err != nil {
		t.Fatalf("Delete returned error: %v", err)
	}
}
func TestHTTPStorageNodeClientIntegration(t *testing.T) {
	engine, err := disk.New(t.TempDir())
	if err != nil {
		t.Fatalf("create disk engine: %v", err)
	}
	t.Cleanup(func() {
		if err := engine.Close(); err != nil {
			t.Errorf("close storage engine: %v", err)
		}
	})
	nodeServer, err := node.New(engine)
	if err != nil {
		t.Fatalf("create node server: %v", err)
	}

	httpServer := httptest.NewServer(nodeServer)
	defer httpServer.Close()

	client := NewHTTPStorageNodeClient(httpServer.Client())

	const (
		uploadID    = "integration-reservation-123"
		objectKey   = "documents/report.txt"
		filename    = "report.txt"
		contentType = "text/plain"
		body        = "Hello from Minigo integration test!"
	)

	ctx := context.Background()
	storageNode := coordinator.Node{
		ID:      "node-1",
		Address: httpServer.URL,
	}

	metadata := storage.ObjectMetadata{
		Filename:    filename,
		ContentType: contentType,
		UploadID:    uploadID,
	}

	// PUT
	putInfo, err := client.Put(
		ctx,
		storageNode,
		objectKey,
		metadata,
		strings.NewReader(body),
	)
	if err != nil {
		t.Fatalf("Put failed: %v", err)
	}

	if putInfo.Key != objectKey || putInfo.Size != int64(len(body)) {
		t.Fatalf("unexpected PUT metadata: %#v", putInfo)
	}

	// GET
	reader, getInfo, err := client.Get(ctx, storageNode, objectKey)
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}

	downloaded, readErr := io.ReadAll(reader)
	closeErr := reader.Close()

	if readErr != nil {
		t.Fatalf("read downloaded object: %v", readErr)
	}
	if closeErr != nil {
		t.Fatalf("close downloaded object: %v", closeErr)
	}

	if string(downloaded) != body {
		t.Fatalf("unexpected downloaded content: %q", downloaded)
	}

	if getInfo.Key != objectKey ||
		getInfo.Filename != filename ||
		getInfo.ContentType != contentType ||
		getInfo.Size != int64(len(body)) ||
		getInfo.Checksum != putInfo.Checksum {
		t.Fatalf("unexpected GET metadata: %#v", getInfo)
	}

	// STAT
	statInfo, err := client.Stat(ctx, storageNode, objectKey)
	if err != nil {
		t.Fatalf("Stat failed: %v", err)
	}

	if statInfo.Key != putInfo.Key ||
		statInfo.Filename != putInfo.Filename ||
		statInfo.ContentType != putInfo.ContentType ||
		statInfo.Size != putInfo.Size ||
		statInfo.Checksum != putInfo.Checksum ||
		!statInfo.LastModified.Equal(putInfo.LastModified.Truncate(time.Second)) {
		t.Fatalf("STAT metadata mismatch:\n got: %#v\nwant: %#v", statInfo, putInfo)
	}

	// DELETE
	if err := client.Delete(ctx, storageNode, objectKey); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}

	// Verify deletion
	_, _, err = client.Get(ctx, storageNode, objectKey)
	if err == nil {
		t.Fatal("expected Get to fail after deletion")
	}
}
func TestHTTPStorageNodeClientStatRejectsInvalidStatus(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "storage unavailable", http.StatusServiceUnavailable)
	}))
	defer server.Close()

	client := NewHTTPStorageNodeClient(server.Client())

	_, err := client.Stat(
		context.Background(),
		coordinator.Node{Address: server.URL},
		"report.pdf",
	)

	requireNodeHTTPError(t, err, "stat", http.StatusServiceUnavailable)
}
func TestHTTPStorageNodeClientDeleteRejectsInvalidStatus(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "internal error", http.StatusInternalServerError)
	}))
	defer server.Close()

	client := NewHTTPStorageNodeClient(server.Client())

	err := client.Delete(
		context.Background(),
		coordinator.Node{Address: server.URL},
		"report.pdf",
	)

	requireNodeHTTPError(t, err, "delete", http.StatusInternalServerError)
}
func TestHTTPStorageNodeClientDeleteIfUploadID(t *testing.T) {
	const (
		objectKey = "documents/report.pdf"
		uploadID  = "reservation-delete-123"
	)

	server := httptest.NewServer(http.HandlerFunc(func(
		w http.ResponseWriter,
		r *http.Request,
	) {
		if r.Method != http.MethodDelete {
			t.Errorf("expected DELETE, got %s", r.Method)
		}

		if got := r.Header.Get("X-Upload-ID"); got != uploadID {
			t.Errorf("unexpected UploadID: got %q, want %q", got, uploadID)
		}

		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	client := NewHTTPStorageNodeClient(server.Client())

	err := client.DeleteIfUploadID(
		context.Background(),
		coordinator.Node{Address: server.URL},
		objectKey,
		uploadID,
	)
	if err != nil {
		t.Fatalf("DeleteIfUploadID returned error: %v", err)
	}
}

func TestHTTPStorageNodeClientDeleteIfUploadIDConflict(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(
		w http.ResponseWriter,
		r *http.Request,
	) {
		w.WriteHeader(http.StatusConflict)
	}))
	defer server.Close()

	client := NewHTTPStorageNodeClient(server.Client())

	err := client.DeleteIfUploadID(
		context.Background(),
		coordinator.Node{Address: server.URL},
		"documents/report.pdf",
		"wrong-owner",
	)

	var nodeErr *NodeHTTPError
	if !errors.As(err, &nodeErr) {
		t.Fatalf("expected NodeHTTPError, got %v", err)
	}

	if nodeErr.StatusCode != http.StatusConflict {
		t.Fatalf(
			"expected status %d, got %d",
			http.StatusConflict,
			nodeErr.StatusCode,
		)
	}
}
