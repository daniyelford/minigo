package disk

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"

	"minigo/pkg/storage"
)

func TestStorageLifecycle(t *testing.T) {
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	key := "videos/test.mp4"
	content := "minigo test content"

	// PUT
	created, err := engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{},
		strings.NewReader(content),
	)
	if err != nil {
		t.Fatal(err)
	}

	if created.Size != int64(len(content)) {
		t.Fatalf("unexpected size: %d", created.Size)
	}

	if created.Checksum == "" {
		t.Fatal("checksum is empty")
	}

	// DUPLICATE PUT
	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{},
		strings.NewReader(content),
	)

	if !errors.Is(err, storage.ErrObjectAlreadyExists) {
		t.Fatalf("expected ErrObjectAlreadyExists, got %v", err)
	}

	// GET
	reader, info, err := engine.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}

	data, readErr := io.ReadAll(reader)
	closeErr := reader.Close()

	if readErr != nil {
		t.Fatal(readErr)
	}

	if closeErr != nil {
		t.Fatal(closeErr)
	}

	if string(data) != content {
		t.Fatalf("unexpected content: %s", data)
	}

	if info.Size != created.Size {
		t.Fatal("GET returned incorrect size")
	}

	// STAT
	stat, err := engine.Stat(ctx, key)
	if err != nil {
		t.Fatal(err)
	}

	if stat.Size != created.Size {
		t.Fatal("STAT returned incorrect size")
	}

	// DELETE
	if err := engine.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}

	// VERIFY DELETE
	_, _, err = engine.Get(ctx, key)

	if !errors.Is(err, storage.ErrObjectNotFound) {
		t.Fatalf("expected ErrObjectNotFound, got %v", err)
	}
}

func TestStorageInvalidKey(t *testing.T) {
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	_, err = engine.Put(
		context.Background(),
		"",
		storage.ObjectMetadata{},
		strings.NewReader("test"),
	)

	if !errors.Is(err, storage.ErrInvalidKey) {
		t.Fatalf("expected ErrInvalidKey, got %v", err)
	}
}

func TestEngineConcurrentPutSameKey(t *testing.T) {
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	const workers = 10

	ctx := context.Background()
	key := "concurrent/shared-object.txt"

	var wg sync.WaitGroup
	var mu sync.Mutex

	successCount := 0
	alreadyExistsCount := 0
	unexpectedErrors := make([]error, 0)

	for i := 0; i < workers; i++ {
		wg.Add(1)

		go func(id int) {
			defer wg.Done()

			content := fmt.Sprintf("upload-%d", id)

			_, err := engine.Put(
				ctx,
				key,
				storage.ObjectMetadata{
					UploadID: fmt.Sprintf("upload-id-%d", id),
				},
				strings.NewReader(content),
			)

			mu.Lock()
			defer mu.Unlock()

			switch {
			case err == nil:
				successCount++

			case errors.Is(err, storage.ErrObjectAlreadyExists):
				alreadyExistsCount++

			default:
				unexpectedErrors = append(unexpectedErrors, err)
			}
		}(i)
	}

	wg.Wait()

	if successCount != 1 {
		t.Fatalf("expected exactly 1 successful upload, got %d", successCount)
	}

	if alreadyExistsCount != workers-1 {
		t.Fatalf(
			"expected %d rejected uploads, got %d",
			workers-1,
			alreadyExistsCount,
		)
	}

	if len(unexpectedErrors) > 0 {
		t.Fatalf("unexpected upload errors: %v", unexpectedErrors)
	}

	reader, info, err := engine.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}

	if len(data) == 0 {
		t.Fatal("stored object is empty")
	}

	if info.Size != int64(len(data)) {
		t.Fatalf(
			"metadata size mismatch: metadata=%d actual=%d",
			info.Size,
			len(data),
		)
	}

	metadata, err := readMetadata(
		metadataPath(engine.objectPath(key)),
		key,
	)
	if err != nil {
		t.Fatal(err)
	}

	if metadata.UploadID == "" {
		t.Fatal("stored metadata has empty UploadID")
	}
}

func TestConcurrentPutAndDeleteIfUploadIDPreservesExistingObject(t *testing.T) {
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	key := "concurrent/protected-object.txt"

	const (
		winnerID = "winner-upload-id"
		loserID  = "loser-upload-id"
		content  = "original winner content"
	)

	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{UploadID: winnerID},
		strings.NewReader(content),
	)
	if err != nil {
		t.Fatal(err)
	}

	start := make(chan struct{})
	var wg sync.WaitGroup

	var putErr error
	var deleteErr error

	wg.Add(2)

	go func() {
		defer wg.Done()
		<-start

		_, putErr = engine.Put(
			ctx,
			key,
			storage.ObjectMetadata{UploadID: loserID},
			strings.NewReader("loser content"),
		)
	}()

	go func() {
		defer wg.Done()
		<-start

		deleteErr = engine.DeleteIfUploadID(
			ctx,
			key,
			loserID,
		)
	}()

	close(start)
	wg.Wait()

	if !errors.Is(putErr, storage.ErrObjectAlreadyExists) {
		t.Fatalf(
			"expected PUT to return ErrObjectAlreadyExists, got %v",
			putErr,
		)
	}

	if !errors.Is(deleteErr, storage.ErrUploadIDMismatch) {
		t.Fatalf(
			"expected DeleteIfUploadID to return ErrUploadIDMismatch, got %v",
			deleteErr,
		)
	}

	reader, info, err := engine.Get(ctx, key)
	if err != nil {
		t.Fatalf("original object was removed: %v", err)
	}
	defer reader.Close()

	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}

	if string(data) != content {
		t.Fatalf("original content changed: %q", data)
	}

	if info.Size != int64(len(content)) {
		t.Fatalf("unexpected object size: %d", info.Size)
	}

	metadata, err := readMetadata(
		metadataPath(engine.objectPath(key)),
		key,
	)
	if err != nil {
		t.Fatal(err)
	}

	if metadata.UploadID != winnerID {
		t.Fatalf(
			"metadata UploadID changed: expected %q, got %q",
			winnerID,
			metadata.UploadID,
		)
	}
}
func TestCloseWaitsForOpenReader(t *testing.T) {
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	key := "close-reader-test.txt"

	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{},
		strings.NewReader("test content"),
	)
	if err != nil {
		t.Fatal(err)
	}

	reader, _, err := engine.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- engine.Close()
	}()

	select {
	case err := <-closeDone:
		t.Fatalf("Close returned before reader was closed: %v", err)
	default:
	}

	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}

	if err := <-closeDone; err != nil {
		t.Fatalf("Close failed: %v", err)
	}
}
func TestOperationsRejectedAfterCloseStarts(t *testing.T) {
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	if err := engine.beginOperation(); err != nil {
		t.Fatal(err)
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- engine.Close()
	}()

	for {
		engine.lifecycleMu.Lock()
		closing := engine.closing
		engine.lifecycleMu.Unlock()

		if closing {
			break
		}
	}

	if err := engine.beginOperation(); !errors.Is(err, storage.ErrInvalidEngine) {
		t.Fatalf("expected ErrInvalidEngine, got %v", err)
	}

	engine.endOperation()

	if err := <-closeDone; err != nil {
		t.Fatalf("Close failed: %v", err)
	}
}
func TestCloseWaitsForActiveOperation(t *testing.T) {
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	if err := engine.beginOperation(); err != nil {
		t.Fatal(err)
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- engine.Close()
	}()

	for {
		engine.lifecycleMu.Lock()
		closing := engine.closing
		engine.lifecycleMu.Unlock()

		if closing {
			break
		}
	}

	select {
	case err := <-closeDone:
		t.Fatalf("Close returned while operation was active: %v", err)
	default:
	}

	engine.endOperation()

	if err := <-closeDone; err != nil {
		t.Fatalf("Close failed: %v", err)
	}
}
func TestConcurrentCloseIsSafe(t *testing.T) {
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	const callers = 10

	start := make(chan struct{})
	errs := make(chan error, callers)

	var wg sync.WaitGroup

	for range callers {
		wg.Add(1)

		go func() {
			defer wg.Done()
			<-start
			errs <- engine.Close()
		}()
	}

	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Close failed: %v", err)
		}
	}
}
