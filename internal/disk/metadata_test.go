package disk

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"minigo/pkg/storage"
)

func TestMetadataSurvivesEngineRestart(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	engine1, err := newTestEngine(t, root)
	if err != nil {
		t.Fatal(err)
	}

	content := "minigo persistent metadata"

	putInfo, err := engine1.Put(
		ctx,
		"documents/test.txt",
		storage.ObjectMetadata{
			UploadID: "persistent-upload-456",
		},
		strings.NewReader(content),
	)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate a process restart.
	engine2, err := newTestEngine(t, root)
	if err != nil {
		t.Fatal(err)
	}
	persistedMetadata, err := readMetadata(
		metadataPath(engine2.objectPath("documents/test.txt")),
		"documents/test.txt",
	)
	if err != nil {
		t.Fatalf("read persisted metadata: %v", err)
	}

	if persistedMetadata.UploadID != "persistent-upload-456" {
		t.Fatalf(
			"UploadID was not persisted: got %q, want %q",
			persistedMetadata.UploadID,
			"persistent-upload-456",
		)
	}
	reader, getInfo, err := engine2.Get(ctx, "documents/test.txt")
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
		t.Fatalf("unexpected content: %q", string(data))
	}

	if getInfo.Checksum != putInfo.Checksum {
		t.Fatalf("checksum mismatch: PUT=%s GET=%s",
			putInfo.Checksum, getInfo.Checksum)
	}

	statInfo, err := engine2.Stat(ctx, "documents/test.txt")
	if err != nil {
		t.Fatal(err)
	}

	if statInfo.Checksum != putInfo.Checksum {
		t.Fatal("Stat did not return persisted checksum")
	}
}

func TestCorruptMetadata(t *testing.T) {
	ctx := context.Background()
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	key := "test.txt"

	if _, err := engine.Put(ctx, key, storage.ObjectMetadata{}, strings.NewReader("hello")); err != nil {
		t.Fatal(err)
	}

	metaPath := metadataPath(engine.objectPath(key))

	if err := os.WriteFile(metaPath, []byte("{invalid"), 0600); err != nil {
		t.Fatal(err)
	}

	if _, err := engine.Stat(ctx, key); !errors.Is(err, storage.ErrCorruptMetadata) {
		t.Fatalf("expected ErrCorruptMetadata, got %v", err)
	}
}
func TestDeleteIfUploadID(t *testing.T) {
	ctx := context.Background()
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	key := "documents/conditional-delete.txt"
	uploadID := "upload-owner-123"

	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{
			UploadID: uploadID,
		},
		strings.NewReader("conditional delete test"),
	)
	if err != nil {
		t.Fatal(err)
	}

	if err := engine.DeleteIfUploadID(ctx, key, uploadID); err != nil {
		t.Fatalf("DeleteIfUploadID failed: %v", err)
	}

	if _, _, err := engine.Get(ctx, key); !errors.Is(err, storage.ErrObjectNotFound) {
		t.Fatalf("expected ErrObjectNotFound after delete, got %v", err)
	}

	if _, err := os.Stat(metadataPath(engine.objectPath(key))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected metadata to be removed, got %v", err)
	}
}

func TestDeleteIfUploadIDMismatchPreservesObject(t *testing.T) {
	ctx := context.Background()
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	key := "documents/owned-object.txt"

	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{
			UploadID: "original-owner",
		},
		strings.NewReader("must remain"),
	)
	if err != nil {
		t.Fatal(err)
	}

	err = engine.DeleteIfUploadID(ctx, key, "different-owner")
	if !errors.Is(err, storage.ErrUploadIDMismatch) {
		t.Fatalf("expected ErrUploadIDMismatch, got %v", err)
	}

	reader, _, err := engine.Get(ctx, key)
	if err != nil {
		t.Fatalf("object should remain after ownership mismatch: %v", err)
	}
	defer reader.Close()

	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}

	if string(data) != "must remain" {
		t.Fatalf("unexpected object content: %q", data)
	}
}
func TestDeleteIfUploadIDRejectsEmptyID(t *testing.T) {
	ctx := context.Background()
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	key := "documents/empty-id.txt"

	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{
			UploadID: "valid-owner",
		},
		strings.NewReader("must remain"),
	)
	if err != nil {
		t.Fatal(err)
	}

	err = engine.DeleteIfUploadID(ctx, key, "")
	if !errors.Is(err, storage.ErrInvalidUploadID) {
		t.Fatalf("expected ErrInvalidUploadID, got %v", err)
	}

	reader, _, err := engine.Get(ctx, key)
	if err != nil {
		t.Fatalf("object should remain after empty UploadID: %v", err)
	}

	if err := reader.Close(); err != nil {
		t.Fatalf("close object reader: %v", err)
	}
}

func TestDeleteIfUploadIDRejectsCorruptMetadata(t *testing.T) {
	ctx := context.Background()
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	key := "documents/corrupt-owner.txt"

	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{
			UploadID: "valid-owner",
		},
		strings.NewReader("must remain"),
	)
	if err != nil {
		t.Fatal(err)
	}

	objectPath := engine.objectPath(key)
	metaPath := metadataPath(objectPath)

	if err := os.WriteFile(metaPath, []byte("{invalid"), 0600); err != nil {
		t.Fatal(err)
	}

	err = engine.DeleteIfUploadID(ctx, key, "valid-owner")
	if !errors.Is(err, storage.ErrCorruptMetadata) {
		t.Fatalf("expected ErrCorruptMetadata, got %v", err)
	}

	if _, err := os.Stat(objectPath); err != nil {
		t.Fatalf("object file should remain after corrupt metadata: %v", err)
	}
}

func TestDeleteIfUploadIDNotFound(t *testing.T) {
	ctx := context.Background()
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	err = engine.DeleteIfUploadID(
		ctx,
		"documents/missing.txt",
		"some-upload-id",
	)

	if !errors.Is(err, storage.ErrCorruptMetadata) &&
		!errors.Is(err, storage.ErrObjectNotFound) {
		t.Fatalf(
			"expected missing-object or corrupt-metadata error, got %v",
			err,
		)
	}
}
func TestDeleteMetadataRemovalFailure(t *testing.T) {
	ctx := context.Background()
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	key := "documents/delete-meta-failure.txt"

	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{},
		strings.NewReader("test content"),
	)
	if err != nil {
		t.Fatal(err)
	}

	objectPath := engine.objectPath(key)
	metaPath := metadataPath(objectPath)
	metaTombstone := tombstoneMetadataPath(objectPath)
	expectedErr := errors.New("simulated metadata removal failure")

	engine.removeFile = func(path string) error {
		if path == metaTombstone {
			return expectedErr
		}
		return nil
	}

	err = engine.Delete(ctx, key)
	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected metadata removal error, got %v", err)
	}

	if _, err := os.Stat(objectPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected original object to be removed, got %v", err)
	}

	if _, err := os.Stat(metaPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected original metadata to be removed, got %v", err)
	}

	if _, err := os.Stat(metaTombstone); err != nil {
		t.Fatalf("expected metadata tombstone to remain, got %v", err)
	}
}
func TestDeleteObjectRenameFailure(t *testing.T) {
	ctx := context.Background()

	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	key := "documents/delete-rename-failure.txt"

	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{},
		strings.NewReader("test content"),
	)
	if err != nil {
		t.Fatal(err)
	}

	objectPath := engine.objectPath(key)
	metaPath := metadataPath(objectPath)
	expectedErr := errors.New("simulated object rename failure")

	engine.renameFile = func(oldPath, newPath string) error {
		if oldPath == objectPath && newPath == tombstonePath(objectPath) {
			return expectedErr
		}
		return nil
	}

	err = engine.Delete(ctx, key)
	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected rename error, got %v", err)
	}

	for _, path := range []string{
		objectPath,
		metaPath,
	} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("expected file to remain at %q: %v", path, err)
		}
	}

	for _, path := range []string{
		tombstonePath(objectPath),
		tombstoneMetadataPath(objectPath),
	} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected tombstone not to exist at %q, got %v", path, err)
		}
	}
}

func TestDeleteIfUploadIDMetadataRenameFailureRollsBackObject(t *testing.T) {
	ctx := context.Background()
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	key := "documents/conditional-delete-rename-failure.txt"
	uploadID := "upload-owner-789"

	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{UploadID: uploadID},
		strings.NewReader("test content"),
	)
	if err != nil {
		t.Fatal(err)
	}

	objectPath := engine.objectPath(key)
	metaPath := metadataPath(objectPath)
	expectedErr := errors.New("simulated metadata rename failure")

	engine.renameFile = func(oldPath, newPath string) error {
		if oldPath == metaPath && newPath == tombstoneMetadataPath(objectPath) {
			return expectedErr
		}
		return nil
	}

	err = engine.DeleteIfUploadID(ctx, key, uploadID)
	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected metadata rename error, got %v", err)
	}

	metadata, err := readMetadata(metaPath, key)
	if err != nil {
		t.Fatalf("expected original metadata to remain: %v", err)
	}
	if metadata.UploadID != uploadID {
		t.Fatalf("unexpected UploadID: got %q, want %q", metadata.UploadID, uploadID)
	}

	reader, _, err := engine.Get(ctx, key)
	if err != nil {
		t.Fatalf("expected object to remain after rollback: %v", err)
	}
	defer reader.Close()

	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "test content" {
		t.Fatalf("unexpected object content: %q", data)
	}

	for _, path := range []string{
		tombstonePath(objectPath),
		tombstoneMetadataPath(objectPath),
	} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected tombstone not to exist at %q, got %v", path, err)
		}
	}
}
func TestDeleteMetadataRenameFailureRollsBackObject(t *testing.T) {
	ctx := context.Background()

	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	key := "documents/delete-metadata-rename-failure.txt"

	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{},
		strings.NewReader("test content"),
	)
	if err != nil {
		t.Fatal(err)
	}

	objectPath := engine.objectPath(key)
	metaPath := metadataPath(objectPath)
	expectedErr := errors.New("simulated metadata rename failure")

	engine.renameFile = func(oldPath, newPath string) error {
		if oldPath == metaPath && newPath == tombstoneMetadataPath(objectPath) {
			return expectedErr
		}
		return nil
	}

	err = engine.Delete(ctx, key)
	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected metadata rename error, got %v", err)
	}

	for _, path := range []string{objectPath, metaPath} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("expected original file to remain at %q: %v", path, err)
		}
	}

	for _, path := range []string{
		tombstonePath(objectPath),
		tombstoneMetadataPath(objectPath),
	} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected tombstone not to exist at %q, got %v", path, err)
		}
	}
}

func TestDeleteIfUploadIDMetadataRemovalFailure(t *testing.T) {
	ctx := context.Background()
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	key := "documents/conditional-delete-meta-failure.txt"
	uploadID := "upload-owner-456"

	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{UploadID: uploadID},
		strings.NewReader("test content"),
	)
	if err != nil {
		t.Fatal(err)
	}

	objectPath := engine.objectPath(key)
	metaPath := metadataPath(objectPath)
	metaTombstone := tombstoneMetadataPath(objectPath)
	expectedErr := errors.New("simulated metadata removal failure")

	engine.removeFile = func(path string) error {
		if path == metaTombstone {
			return expectedErr
		}
		return nil
	}

	err = engine.DeleteIfUploadID(ctx, key, uploadID)
	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected metadata removal error, got %v", err)
	}

	if _, err := os.Stat(objectPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected original object to be removed, got %v", err)
	}

	if _, err := os.Stat(metaPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected original metadata to be removed, got %v", err)
	}

	if _, err := os.Stat(metaTombstone); err != nil {
		t.Fatalf("expected metadata tombstone to remain, got %v", err)
	}
}

func TestNewRecoversCompletedDeletion(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()

	engine, err := newTestEngine(t, root)
	if err != nil {
		t.Fatal(err)
	}

	key := "documents/recover-completed-delete.txt"

	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{},
		strings.NewReader("test content"),
	)
	if err != nil {
		t.Fatal(err)
	}

	objectPath := engine.objectPath(key)
	metaPath := metadataPath(objectPath)

	if err := os.Rename(objectPath, tombstonePath(objectPath)); err != nil {
		t.Fatal(err)
	}

	if err := os.Rename(metaPath, tombstoneMetadataPath(objectPath)); err != nil {
		t.Fatal(err)
	}

	recovered, err := newTestEngine(t, root)
	if err != nil {
		t.Fatalf("New should recover interrupted deletion: %v", err)
	}

	if _, err := os.Stat(objectPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected deleted object to remain absent, got %v", err)
	}

	if _, err := os.Stat(metaPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected deleted metadata to remain absent, got %v", err)
	}

	for _, path := range []string{
		tombstonePath(objectPath),
		tombstoneMetadataPath(objectPath),
	} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected tombstone cleanup at %q, got %v", path, err)
		}
	}

	if _, _, err := recovered.Get(ctx, key); !errors.Is(err, storage.ErrObjectNotFound) {
		t.Fatalf("expected object to remain deleted after recovery, got %v", err)
	}
}
func TestNewRecoversInterruptedDeletion(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()

	engine, err := newTestEngine(t, root)
	if err != nil {
		t.Fatal(err)
	}

	key := "documents/recover-interrupted-delete.txt"
	content := "test content"

	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{},
		strings.NewReader(content),
	)
	if err != nil {
		t.Fatal(err)
	}

	objectPath := engine.objectPath(key)
	metaPath := metadataPath(objectPath)
	objectTombstone := tombstonePath(objectPath)

	if err := os.Rename(objectPath, objectTombstone); err != nil {
		t.Fatal(err)
	}

	// Original metadata still exists: recovery must restore the object.
	recovered, err := newTestEngine(t, root)
	if err != nil {
		t.Fatalf("New should recover interrupted deletion: %v", err)
	}

	data, info, err := recovered.Get(ctx, key)
	if err != nil {
		t.Fatalf("expected object to be restored: %v", err)
	}
	defer data.Close()

	got, err := io.ReadAll(data)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != content {
		t.Fatalf("unexpected object content: %q", got)
	}
	if info.Key != key {
		t.Fatalf("unexpected object key: %q", info.Key)
	}

	if _, err := os.Stat(metaPath); err != nil {
		t.Fatalf("expected original metadata to remain: %v", err)
	}
	if _, err := os.Lstat(objectTombstone); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected object tombstone to be restored: %v", err)
	}
}
func TestNewRecoversMetadataTombstoneOnly(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()

	engine, err := newTestEngine(t, root)
	if err != nil {
		t.Fatal(err)
	}

	key := "documents/recover-metadata-tombstone.txt"
	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{},
		strings.NewReader("test content"),
	)
	if err != nil {
		t.Fatal(err)
	}

	objectPath := engine.objectPath(key)
	metaPath := metadataPath(objectPath)
	metaTombstone := tombstoneMetadataPath(objectPath)

	if err := os.Remove(objectPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(metaPath, metaTombstone); err != nil {
		t.Fatal(err)
	}

	recovered, err := newTestEngine(t, root)
	if err != nil {
		t.Fatalf("New should clean metadata tombstone: %v", err)
	}

	if _, err := os.Lstat(metaTombstone); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected metadata tombstone cleanup, got %v", err)
	}

	if _, err := recovered.Stat(ctx, key); !errors.Is(err, storage.ErrObjectNotFound) {
		t.Fatalf("expected object to remain deleted, got %v", err)
	}
}
func TestNewRejectsObjectAndTombstoneConflict(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()

	engine, err := newTestEngine(t, root)
	if err != nil {
		t.Fatal(err)
	}

	key := "documents/recovery-conflict.txt"
	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{},
		strings.NewReader("test content"),
	)
	if err != nil {
		t.Fatal(err)
	}

	objectPath := engine.objectPath(key)
	objectTombstone := tombstonePath(objectPath)

	if err := os.Rename(objectPath, objectTombstone); err != nil {
		t.Fatal(err)
	}

	// Recreate the original object to simulate an ambiguous state.
	if err := os.WriteFile(objectPath, []byte("conflicting content"), 0600); err != nil {
		t.Fatal(err)
	}
	_, err = New(root)
	if err == nil {
		t.Fatal("expected New to reject conflicting object and tombstone")
	}

	for _, path := range []string{objectPath, objectTombstone} {
		if _, statErr := os.Stat(path); statErr != nil {
			t.Fatalf("expected recovery to preserve %q, got %v", path, statErr)
		}
	}
}
func TestNewRejectsMetadataAndTombstoneConflict(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()

	engine, err := newTestEngine(t, root)
	if err != nil {
		t.Fatal(err)
	}

	key := "documents/recovery-metadata-conflict.txt"
	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{},
		strings.NewReader("test content"),
	)
	if err != nil {
		t.Fatal(err)
	}

	objectPath := engine.objectPath(key)
	metaPath := metadataPath(objectPath)
	metaTombstone := tombstoneMetadataPath(objectPath)

	if err := os.Rename(metaPath, metaTombstone); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(metaPath, []byte("conflicting metadata"), 0600); err != nil {
		t.Fatal(err)
	}

	_, err = newTestEngine(t, root)
	if err == nil {
		t.Fatal("expected New to reject conflicting metadata files")
	}

	for _, path := range []string{metaPath, metaTombstone} {
		if _, statErr := os.Stat(path); statErr != nil {
			t.Fatalf("expected recovery to preserve %q, got %v", path, statErr)
		}
	}
}
func TestNewRejectsDirectoryAsObjectTombstone(t *testing.T) {
	root := t.TempDir()

	engine, err := newTestEngine(t, root)
	if err != nil {
		t.Fatal(err)
	}

	key := "documents/recovery-directory-tombstone.txt"
	_, err = engine.Put(
		context.Background(),
		key,
		storage.ObjectMetadata{},
		strings.NewReader("test content"),
	)
	if err != nil {
		t.Fatal(err)
	}

	objectTombstone := tombstonePath(engine.objectPath(key))

	if err := os.MkdirAll(objectTombstone, 0750); err != nil {
		t.Fatal(err)
	}

	_, err = newTestEngine(t, root)
	if err == nil {
		t.Fatal("expected New to reject directory as object tombstone")
	}

	info, err := os.Stat(objectTombstone)
	if err != nil {
		t.Fatalf("expected tombstone directory to remain: %v", err)
	}
	if !info.IsDir() {
		t.Fatal("expected tombstone path to remain a directory")
	}
}
func TestNewRejectsInvalidTombstoneName(t *testing.T) {
	root := t.TempDir()
	objectDir := filepath.Join(root, "objects")

	if err := os.MkdirAll(objectDir, 0750); err != nil {
		t.Fatal(err)
	}

	objectPath := filepath.Join(objectDir, "stray")
	metaPath := objectPath + ".meta"
	tombstone := objectPath + ".deleting"

	if err := os.WriteFile(metaPath, []byte("metadata"), 0600); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(tombstone, []byte("unknown"), 0600); err != nil {
		t.Fatal(err)
	}

	_, err := newTestEngine(t, root)
	if err == nil {
		t.Fatal("expected New to reject invalid tombstone name")
	}

	for _, path := range []string{metaPath, tombstone} {
		if _, statErr := os.Stat(path); statErr != nil {
			t.Fatalf("expected file to remain at %q: %v", path, statErr)
		}
	}
}

func TestDeleteMetadataRenameAndRollbackFailure(t *testing.T) {
	ctx := context.Background()
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	key := "documents/delete-rollback-failure.txt"
	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{},
		strings.NewReader("test content"),
	)
	if err != nil {
		t.Fatal(err)
	}

	objectPath := engine.objectPath(key)
	metaPath := metadataPath(objectPath)
	objectTombstone := tombstonePath(objectPath)
	metaTombstone := tombstoneMetadataPath(objectPath)

	metadataRenameErr := errors.New("simulated metadata rename failure")
	rollbackErr := errors.New("simulated object rollback failure")

	engine.renameFile = func(oldPath, newPath string) error {
		switch {
		case oldPath == metaPath && newPath == metaTombstone:
			return metadataRenameErr

		case oldPath == objectTombstone && newPath == objectPath:
			return rollbackErr

		default:
			return nil
		}
	}

	err = engine.Delete(ctx, key)

	if !errors.Is(err, metadataRenameErr) {
		t.Fatalf("expected metadata rename error, got %v", err)
	}
	if !errors.Is(err, rollbackErr) {
		t.Fatalf("expected rollback error, got %v", err)
	}

	if _, err := os.Stat(objectPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected original object to be absent, got %v", err)
	}
	if _, err := os.Stat(objectTombstone); err != nil {
		t.Fatalf("expected object tombstone to remain, got %v", err)
	}
	if _, err := os.Stat(metaPath); err != nil {
		t.Fatalf("expected original metadata to remain, got %v", err)
	}
	if _, err := os.Stat(metaTombstone); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected metadata tombstone to be absent, got %v", err)
	}
}

func TestNewRecoversFailedDeletionRollback(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()

	engine, err := newTestEngine(t, root)
	if err != nil {
		t.Fatal(err)
	}

	key := "documents/recover-failed-rollback.txt"
	content := "preserve this object"

	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{},
		strings.NewReader(content),
	)
	if err != nil {
		t.Fatal(err)
	}

	objectPath := engine.objectPath(key)
	metaPath := metadataPath(objectPath)
	objectTombstone := tombstonePath(objectPath)

	if err := os.Rename(objectPath, objectTombstone); err != nil {
		t.Fatal(err)
	}

	// Simulate restart after metadata rename and rollback both failed.
	recovered, err := newTestEngine(t, root)
	if err != nil {
		t.Fatalf("New should restore object from tombstone: %v", err)
	}

	reader, _, err := recovered.Get(ctx, key)
	if err != nil {
		t.Fatalf("expected object to be restored: %v", err)
	}
	defer reader.Close()

	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}

	if string(data) != content {
		t.Fatalf("unexpected object content: got %q, want %q", data, content)
	}

	if _, err := os.Stat(metaPath); err != nil {
		t.Fatalf("expected original metadata to remain: %v", err)
	}

	if _, err := os.Lstat(objectTombstone); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected object tombstone to be restored: %v", err)
	}
}

func TestDeleteObjectTombstoneRemovalFailure(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()

	engine, err := newTestEngine(t, root)
	if err != nil {
		t.Fatal(err)
	}

	key := "documents/delete-object-tombstone-failure.txt"

	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{},
		strings.NewReader("test content"),
	)
	if err != nil {
		t.Fatal(err)
	}

	objectPath := engine.objectPath(key)
	metaPath := metadataPath(objectPath)
	objectTombstone := tombstonePath(objectPath)
	metaTombstone := tombstoneMetadataPath(objectPath)

	expectedErr := errors.New("simulated object tombstone removal failure")

	engine.removeFile = func(path string) error {
		if path == objectTombstone {
			return expectedErr
		}
		return nil
	}

	err = engine.Delete(ctx, key)
	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected object tombstone removal error, got %v", err)
	}

	for _, path := range []string{
		objectPath,
		metaPath,
	} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected original file to be absent at %q, got %v", path, err)
		}
	}

	for _, path := range []string{
		objectTombstone,
		metaTombstone,
	} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("expected tombstone to remain at %q: %v", path, err)
		}
	}
}

func TestNewRecoversCompletedDeletionWithRemainingTombstones(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()

	engine, err := newTestEngine(t, root)
	if err != nil {
		t.Fatal(err)
	}

	key := "documents/recover-object-tombstone-failure.txt"

	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{},
		strings.NewReader("test content"),
	)
	if err != nil {
		t.Fatal(err)
	}

	objectPath := engine.objectPath(key)
	objectTombstone := tombstonePath(objectPath)
	metaTombstone := tombstoneMetadataPath(objectPath)

	if err := os.Rename(objectPath, objectTombstone); err != nil {
		t.Fatal(err)
	}

	if err := os.Rename(metadataPath(objectPath), metaTombstone); err != nil {
		t.Fatal(err)
	}

	recovered, err := newTestEngine(t, root)
	if err != nil {
		t.Fatalf("New should complete interrupted deletion: %v", err)
	}

	for _, path := range []string{
		objectPath,
		metadataPath(objectPath),
		objectTombstone,
		metaTombstone,
	} {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("expected path to be absent %q, got %v", path, err)
		}
	}

	if _, _, err := recovered.Get(ctx, key); !errors.Is(err, storage.ErrObjectNotFound) {
		t.Errorf("expected object not found after recovery, got %v", err)
	}
}
func TestPutRejectsRemainingMetadataTombstone(t *testing.T) {
	ctx := context.Background()
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	key := "documents/put-with-metadata-tombstone.txt"

	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{},
		strings.NewReader("original content"),
	)
	if err != nil {
		t.Fatal(err)
	}

	objectPath := engine.objectPath(key)
	metaPath := metadataPath(objectPath)
	metaTombstone := tombstoneMetadataPath(objectPath)

	expectedErr := errors.New("simulated metadata tombstone removal failure")

	engine.removeFile = func(path string) error {
		if path == metaTombstone {
			return expectedErr
		}
		return nil
	}

	err = engine.Delete(ctx, key)
	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected metadata removal error, got %v", err)
	}

	// Confirm the deletion state before testing PUT.
	for _, path := range []string{objectPath, metaPath} {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected original path to be absent %q, got %v", path, err)
		}
	}

	if _, err := os.Lstat(metaTombstone); err != nil {
		t.Fatalf("expected metadata tombstone to remain, got %v", err)
	}

	// PUT must not recreate an object while deletion recovery is pending.
	_, err = engine.Put(
		ctx,
		key,
		storage.ObjectMetadata{},
		strings.NewReader("replacement content"),
	)
	if err == nil {
		t.Fatal("expected PUT to reject key while metadata tombstone remains")
	}

	// The failed PUT must not modify the pending deletion state.
	for _, path := range []string{objectPath, metaPath} {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected path to remain absent %q, got %v", path, err)
		}
	}

	if _, err := os.Lstat(metaTombstone); err != nil {
		t.Fatalf("expected metadata tombstone to remain, got %v", err)
	}
}
func TestNewRejectsDirectoryAsMetadataTombstone(t *testing.T) {
	root := t.TempDir()

	engine, err := newTestEngine(t, root)
	if err != nil {
		t.Fatal(err)
	}

	key := "documents/recovery-metadata-directory-tombstone.txt"

	_, err = engine.Put(
		context.Background(),
		key,
		storage.ObjectMetadata{},
		strings.NewReader("test content"),
	)
	if err != nil {
		t.Fatal(err)
	}

	metaTombstone := tombstoneMetadataPath(engine.objectPath(key))

	if err := os.MkdirAll(metaTombstone, 0750); err != nil {
		t.Fatal(err)
	}

	_, err = newTestEngine(t, root)
	if err == nil {
		t.Fatal("expected New to reject directory as metadata tombstone")
	}

	info, err := os.Stat(metaTombstone)
	if err != nil {
		t.Fatalf("expected metadata tombstone directory to remain: %v", err)
	}

	if !info.IsDir() {
		t.Fatal("expected metadata tombstone path to remain a directory")
	}
}

func TestRecoveryRetriesMetadataTombstoneAfterRemovalFailure(t *testing.T) {
	root := filepath.Join(t.TempDir(), "objects")

	key := "recovery-retry-test"
	sum := sha256.Sum256([]byte(key))
	hash := hex.EncodeToString(sum[:])

	objectDir := filepath.Join(root, hash[:2], hash[2:4])
	if err := os.MkdirAll(objectDir, 0750); err != nil {
		t.Fatal(err)
	}

	objectPath := filepath.Join(objectDir, hash)
	objectTombstone := tombstonePath(objectPath)
	metaTombstone := tombstoneMetadataPath(objectPath)

	if err := os.WriteFile(objectTombstone, []byte("object"), 0600); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(metaTombstone, []byte("metadata"), 0600); err != nil {
		t.Fatal(err)
	}

	expectedErr := errors.New("simulated metadata tombstone removal failure")

	removeFile := func(path string) error {
		if path == metaTombstone {
			return expectedErr
		}
		return os.Remove(path)
	}

	err := recoverDeletionTombstonesWithRemove(root, removeFile)
	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected metadata removal error, got: %v", err)
	}

	if _, err := os.Lstat(objectTombstone); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected object tombstone to be removed, got: %v", err)
	}

	if _, err := os.Lstat(metaTombstone); err != nil {
		t.Fatalf("expected metadata tombstone to remain, got: %v", err)
	}

	if err := recoverDeletionTombstones(root); err != nil {
		t.Fatalf("retry recovery: %v", err)
	}

	if _, err := os.Lstat(metaTombstone); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected metadata tombstone to be removed after retry, got: %v", err)
	}
}
func TestRecoveryRetriesObjectTombstoneAfterRemovalFailure(t *testing.T) {
	root := filepath.Join(t.TempDir(), "objects")

	key := "recovery-object-retry-test"
	sum := sha256.Sum256([]byte(key))
	hash := hex.EncodeToString(sum[:])

	objectDir := filepath.Join(root, hash[:2], hash[2:4])
	if err := os.MkdirAll(objectDir, 0750); err != nil {
		t.Fatal(err)
	}

	objectPath := filepath.Join(objectDir, hash)
	objectTombstone := tombstonePath(objectPath)
	metaTombstone := tombstoneMetadataPath(objectPath)

	if err := os.WriteFile(objectTombstone, []byte("object"), 0600); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(metaTombstone, []byte("metadata"), 0600); err != nil {
		t.Fatal(err)
	}

	expectedErr := errors.New("simulated object tombstone removal failure")

	removeFile := func(path string) error {
		if path == objectTombstone {
			return expectedErr
		}
		return nil
	}

	err := recoverDeletionTombstonesWithRemove(root, removeFile)
	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected object removal error, got: %v", err)
	}

	if _, err := os.Lstat(objectTombstone); err != nil {
		t.Fatalf("expected object tombstone to remain, got: %v", err)
	}

	if _, err := os.Lstat(metaTombstone); err != nil {
		t.Fatalf("expected metadata tombstone to remain, got: %v", err)
	}

	if err := recoverDeletionTombstones(root); err != nil {
		t.Fatalf("retry recovery: %v", err)
	}

	for _, path := range []string{objectTombstone, metaTombstone} {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected tombstone to be removed after retry: %q, got: %v", path, err)
		}
	}
}
func TestRecoveryRetriesObjectRestoreAfterRenameFailure(t *testing.T) {
	root := filepath.Join(t.TempDir(), "objects")

	key := "recovery-rename-retry-test"
	sum := sha256.Sum256([]byte(key))
	hash := hex.EncodeToString(sum[:])

	objectDir := filepath.Join(root, hash[:2], hash[2:4])
	if err := os.MkdirAll(objectDir, 0750); err != nil {
		t.Fatal(err)
	}

	objectPath := filepath.Join(objectDir, hash)
	objectTombstone := tombstonePath(objectPath)
	metaPath := metadataPath(objectPath)

	if err := os.WriteFile(objectTombstone, []byte("object content"), 0600); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(metaPath, []byte("metadata"), 0600); err != nil {
		t.Fatal(err)
	}

	expectedErr := errors.New("simulated object restore rename failure")

	renameFile := func(oldPath, newPath string) error {
		if oldPath == objectTombstone && newPath == objectPath {
			return expectedErr
		}
		return nil
	}

	err := recoverDeletionTombstonesWithRemoveAndRename(
		root,
		os.Remove,
		renameFile,
	)
	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected rename error, got: %v", err)
	}

	if _, err := os.Lstat(objectTombstone); err != nil {
		t.Fatalf("expected object tombstone to remain, got: %v", err)
	}

	if _, err := os.Lstat(objectPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected original object to remain absent, got: %v", err)
	}

	if err := recoverDeletionTombstones(root); err != nil {
		t.Fatalf("retry recovery: %v", err)
	}

	if _, err := os.Lstat(objectTombstone); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected object tombstone to be restored, got: %v", err)
	}

	data, err := os.ReadFile(objectPath)
	if err != nil {
		t.Fatalf("read restored object: %v", err)
	}

	if string(data) != "object content" {
		t.Fatalf("unexpected restored content: %q", data)
	}
}

func TestPutRejectsSymlinkAtObjectPath(t *testing.T) {
	root := t.TempDir()

	engine, err := newTestEngine(t, root)
	if err != nil {
		t.Fatal(err)
	}

	key := "put-symlink-object-test"
	path := engine.objectPath(key)

	if err := os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(root, "symlink-target")
	if err := os.WriteFile(target, []byte("outside object"), 0600); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(target, path); err != nil {
		t.Skipf("symlink is unavailable: %v", err)
	}

	_, err = engine.Put(
		context.Background(),
		key,
		storage.ObjectMetadata{},
		strings.NewReader("new object"),
	)
	if !errors.Is(err, storage.ErrInvalidObjectFile) {
		t.Fatalf("expected ErrInvalidObjectFile, got: %v", err)
	}
	// if !errors.Is(err, storage.ErrObjectAlreadyExists) {
	// 	t.Fatalf("expected ErrObjectAlreadyExists, got: %v", err)
	// }

	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("expected symlink to remain, got: %v", err)
	}
	if info.Mode()&os.ModeSymlink == 0 {
		t.Fatal("expected object path to remain a symlink")
	}

	data, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("read symlink target: %v", err)
	}
	if string(data) != "outside object" {
		t.Fatalf("symlink target was modified: %q", data)
	}
}

func TestPutRejectsDirectoryAtObjectPath(t *testing.T) {
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	key := "put-directory-object-test"
	path := engine.objectPath(key)

	if err := os.MkdirAll(path, 0750); err != nil {
		t.Fatal(err)
	}

	_, err = engine.Put(
		context.Background(),
		key,
		storage.ObjectMetadata{},
		strings.NewReader("new object"),
	)
	if !errors.Is(err, storage.ErrInvalidObjectFile) {
		t.Fatalf("expected ErrInvalidObjectFile, got: %v", err)
	}
	// if !errors.Is(err, storage.ErrObjectAlreadyExists) {
	// 	t.Fatalf("expected ErrObjectAlreadyExists, got: %v", err)
	// }

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("expected directory to remain, got: %v", err)
	}
	if !info.IsDir() {
		t.Fatal("expected object path to remain a directory")
	}
}

func TestDeleteRejectsDirectoryAtObjectPath(t *testing.T) {
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	key := "delete-directory-object-test"
	path := engine.objectPath(key)

	if err := os.MkdirAll(path, 0750); err != nil {
		t.Fatal(err)
	}

	err = engine.Delete(context.Background(), key)
	if !errors.Is(err, storage.ErrInvalidObjectFile) {
		t.Fatalf("expected ErrInvalidObjectFile, got: %v", err)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("expected directory to remain, got: %v", err)
	}
	if !info.IsDir() {
		t.Fatal("expected object path to remain a directory")
	}
}

func TestDeleteIfUploadIDRejectsDirectoryAtObjectPath(t *testing.T) {
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	key := "delete-if-upload-id-directory-test"
	path := engine.objectPath(key)

	if err := os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		t.Fatal(err)
	}

	if err := os.Mkdir(path, 0750); err != nil {
		t.Fatal(err)
	}

	metadata := objectMetadata{
		Version:      metadataVersion,
		Key:          key,
		Filename:     "test.txt",
		ContentType:  "text/plain",
		Size:         0,
		Checksum:     fmt.Sprintf("%x", sha256.Sum256(nil)),
		LastModified: time.Now().UTC(),
		UploadID:     "upload-directory-test",
	}

	if err := writeMetadata(metadataPath(path), metadata); err != nil {
		t.Fatal(err)
	}

	err = engine.DeleteIfUploadID(
		context.Background(),
		key,
		"upload-directory-test",
	)
	if err == nil {
		t.Fatal("expected conditional delete to reject directory object path")
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("expected directory to remain, got: %v", err)
	}
	if !info.IsDir() {
		t.Fatal("expected object path to remain a directory")
	}
}
func TestGetRejectsDirectoryAtObjectPath(t *testing.T) {
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	key := "get-directory-object-test"
	path := engine.objectPath(key)

	if err := os.MkdirAll(path, 0750); err != nil {
		t.Fatal(err)
	}

	_, _, err = engine.Get(context.Background(), key)
	if !errors.Is(err, storage.ErrInvalidObjectFile) {
		t.Fatalf("expected ErrInvalidObjectFile, got: %v", err)
	}
}

func TestStatRejectsDirectoryAtObjectPath(t *testing.T) {
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	key := "stat-directory-object-test"
	path := engine.objectPath(key)

	if err := os.MkdirAll(path, 0750); err != nil {
		t.Fatal(err)
	}

	_, err = engine.Stat(context.Background(), key)
	if !errors.Is(err, storage.ErrInvalidObjectFile) {
		t.Fatalf("expected ErrInvalidObjectFile, got: %v", err)
	}
}
func TestGetRejectsSymlinkAtObjectPath(t *testing.T) {
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	key := "get-symlink-object-test"
	path := engine.objectPath(key)

	if err := os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(engine.root, "symlink-target")
	if err := os.WriteFile(target, []byte("outside object"), 0600); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(target, path); err != nil {
		t.Skipf("symlink is unavailable: %v", err)
	}

	reader, _, err := engine.Get(context.Background(), key)
	if err == nil {
		if reader != nil {
			reader.Close()
		}
		t.Fatal("expected Get to reject symlink object")
	}

	if reader != nil {
		reader.Close()
	}
}

func TestStatRejectsSymlinkAtObjectPath(t *testing.T) {
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	key := "stat-symlink-object-test"
	path := engine.objectPath(key)

	if err := os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(engine.root, "symlink-target")
	if err := os.WriteFile(target, []byte("outside object"), 0600); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(target, path); err != nil {
		t.Skipf("symlink is unavailable: %v", err)
	}

	_, err = engine.Stat(context.Background(), key)
	if !errors.Is(err, storage.ErrInvalidObjectFile) {
		t.Fatalf("expected ErrInvalidObjectFile, got: %v", err)
	}
}
func TestDeleteRejectsSymlinkAtObjectPath(t *testing.T) {
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	key := "delete-symlink-object-test"
	path := engine.objectPath(key)

	if err := os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(engine.root, "symlink-target")
	if err := os.WriteFile(target, []byte("outside object"), 0600); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(target, path); err != nil {
		t.Skipf("symlink is unavailable: %v", err)
	}

	err = engine.Delete(context.Background(), key)
	if !errors.Is(err, storage.ErrInvalidObjectFile) {
		t.Fatalf("expected ErrInvalidObjectFile, got: %v", err)
	}

	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("expected symlink to remain, got: %v", err)
	}
	if info.Mode()&os.ModeSymlink == 0 {
		t.Fatal("expected object path to remain a symlink")
	}

	data, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("read symlink target: %v", err)
	}
	if string(data) != "outside object" {
		t.Fatalf("symlink target was modified: %q", data)
	}
}
func TestDeleteIfUploadIDRejectsSymlinkAtObjectPath(t *testing.T) {
	engine, err := newTestEngine(t, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	key := "delete-if-upload-id-symlink-test"
	path := engine.objectPath(key)

	if err := os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(engine.root, "symlink-target")
	if err := os.WriteFile(target, []byte("outside object"), 0600); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(target, path); err != nil {
		t.Skipf("symlink is unavailable: %v", err)
	}

	metadata := objectMetadata{
		Version:      metadataVersion,
		Key:          key,
		Filename:     "test.txt",
		ContentType:  "text/plain",
		Size:         int64(len("outside object")),
		Checksum:     fmt.Sprintf("%x", sha256.Sum256([]byte("outside object"))),
		LastModified: time.Now().UTC(),
		UploadID:     "upload-symlink-test",
	}

	if err := writeMetadata(metadataPath(path), metadata); err != nil {
		t.Fatal(err)
	}

	err = engine.DeleteIfUploadID(
		context.Background(),
		key,
		"upload-symlink-test",
	)
	if !errors.Is(err, storage.ErrInvalidObjectFile) {
		t.Fatalf("expected ErrInvalidObjectFile, got: %v", err)
	}

	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("expected symlink to remain, got: %v", err)
	}
	if info.Mode()&os.ModeSymlink == 0 {
		t.Fatal("expected object path to remain a symlink")
	}

	data, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("read symlink target: %v", err)
	}
	if string(data) != "outside object" {
		t.Fatalf("symlink target was modified: %q", data)
	}
}

func TestNewRejectsSymlinkAtObjectTombstone(t *testing.T) {
	root := t.TempDir()
	objectDir := filepath.Join(root, "objects")

	engine, err := newTestEngine(t, root)
	if err != nil {
		t.Fatal(err)
	}

	key := "recovery-object-tombstone-symlink-test"
	objectPath := engine.objectPath(key)
	objectTombstone := tombstonePath(objectPath)

	if err := os.MkdirAll(filepath.Dir(objectPath), 0750); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(root, "inside-target")
	if err := os.WriteFile(target, []byte("outside object"), 0600); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(target, objectTombstone); err != nil {
		t.Skipf("symlink is unavailable: %v", err)
	}

	_, err = newTestEngine(t, root)
	if err == nil {
		t.Fatal("expected recovery to reject symlink tombstone")
	}

	info, err := os.Lstat(objectTombstone)
	if err != nil {
		t.Fatalf("expected tombstone symlink to remain: %v", err)
	}
	if info.Mode()&os.ModeSymlink == 0 {
		t.Fatal("expected object tombstone to remain a symlink")
	}

	data, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("read external target: %v", err)
	}
	if string(data) != "outside object" {
		t.Fatalf("external target was modified: %q", data)
	}

	_ = objectDir
}

func TestNewRejectsSymlinkAtMetadataTombstone(t *testing.T) {
	root := t.TempDir()

	engine, err := newTestEngine(t, root)
	if err != nil {
		t.Fatal(err)
	}

	key := "recovery-metadata-tombstone-symlink-test"
	objectPath := engine.objectPath(key)
	metaTombstone := tombstoneMetadataPath(objectPath)

	if err := os.MkdirAll(filepath.Dir(objectPath), 0750); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(root, "inside-metadata")
	if err := os.WriteFile(target, []byte("outside metadata"), 0600); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(target, metaTombstone); err != nil {
		t.Skipf("symlink is unavailable: %v", err)
	}

	_, err = newTestEngine(t, root)
	if err == nil {
		t.Fatal("expected recovery to reject metadata tombstone symlink")
	}

	info, err := os.Lstat(metaTombstone)
	if err != nil {
		t.Fatalf("expected metadata tombstone symlink to remain: %v", err)
	}
	if info.Mode()&os.ModeSymlink == 0 {
		t.Fatal("expected metadata tombstone to remain a symlink")
	}

	data, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("read external target: %v", err)
	}
	if string(data) != "outside metadata" {
		t.Fatalf("external target was modified: %q", data)
	}
}
func TestNewRejectsSymlinkAtOriginalObjectPathDuringRecovery(t *testing.T) {
	root := t.TempDir()

	engine, err := newTestEngine(t, root)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	key := "recovery/original-object-symlink.txt"
	objectPath := engine.objectPath(key)
	objectTombstone := tombstonePath(objectPath)
	metaPath := metadataPath(objectPath)

	if err := os.MkdirAll(filepath.Dir(objectPath), 0750); err != nil {
		t.Fatalf("MkdirAll() error = %v", err)
	}
	targetPath := filepath.Join(root, "inside-object.txt")
	targetContent := []byte("outside object")

	if err := os.WriteFile(targetPath, targetContent, 0600); err != nil {
		t.Fatalf("WriteFile(target) error = %v", err)
	}

	if err := os.Symlink(targetPath, objectPath); err != nil {
		if errors.Is(err, os.ErrPermission) {
			t.Skipf("symlink is unavailable: %v", err)
		}
		t.Fatalf("Symlink() error = %v", err)
	}

	if err := os.WriteFile(objectTombstone, []byte("tombstone"), 0600); err != nil {
		t.Fatalf("WriteFile(object tombstone) error = %v", err)
	}

	if err := os.WriteFile(metaPath, []byte("metadata"), 0600); err != nil {
		t.Fatalf("WriteFile(metadata) error = %v", err)
	}

	_, err = newTestEngine(t, root)
	if err == nil {
		t.Fatal("New() expected error for symlink at original object path during recovery")
	}

	info, err := os.Lstat(objectPath)
	if err != nil {
		t.Fatalf("Lstat(object) error = %v", err)
	}
	if info.Mode()&os.ModeSymlink == 0 {
		t.Fatal("original object path is no longer a symlink")
	}

	gotContent, err := os.ReadFile(targetPath)
	if err != nil {
		t.Fatalf("ReadFile(target) error = %v", err)
	}
	if !bytes.Equal(gotContent, targetContent) {
		t.Fatalf("target content changed: got %q, want %q", gotContent, targetContent)
	}
}
func TestNewRejectsSymlinkAtOriginalMetadataPathDuringRecovery(t *testing.T) {
	root := t.TempDir()

	engine, err := newTestEngine(t, root)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	key := "recovery/original-metadata-symlink.txt"
	objectPath := engine.objectPath(key)
	objectTombstone := tombstonePath(objectPath)
	metaPath := metadataPath(objectPath)

	if err := os.MkdirAll(filepath.Dir(objectPath), 0750); err != nil {
		t.Fatalf("MkdirAll() error = %v", err)
	}
	targetPath := filepath.Join(root, "inside-metadata.json")
	targetContent := []byte("outside metadata")

	if err := os.WriteFile(targetPath, targetContent, 0600); err != nil {
		t.Fatalf("WriteFile(target) error = %v", err)
	}

	if err := os.Symlink(targetPath, metaPath); err != nil {
		if errors.Is(err, os.ErrPermission) {
			t.Skipf("symlink is unavailable: %v", err)
		}
		t.Fatalf("Symlink() error = %v", err)
	}

	if err := os.WriteFile(objectTombstone, []byte("tombstone"), 0600); err != nil {
		t.Fatalf("WriteFile(object tombstone) error = %v", err)
	}

	_, err = newTestEngine(t, root)
	if err == nil {
		t.Fatal("New() expected error for symlink at original metadata path during recovery")
	}

	info, err := os.Lstat(metaPath)
	if err != nil {
		t.Fatalf("Lstat(metadata) error = %v", err)
	}
	if info.Mode()&os.ModeSymlink == 0 {
		t.Fatal("original metadata path is no longer a symlink")
	}

	gotContent, err := os.ReadFile(targetPath)
	if err != nil {
		t.Fatalf("ReadFile(target) error = %v", err)
	}
	if !bytes.Equal(gotContent, targetContent) {
		t.Fatalf("target content changed: got %q, want %q", gotContent, targetContent)
	}
}
func TestPutRejectsSymlinkAtObjectParentDirectory(t *testing.T) {
	root := t.TempDir()

	engine, err := newTestEngine(t, root)
	if err != nil {
		t.Fatal(err)
	}

	key := "put-parent-directory-symlink-test"
	path := engine.objectPath(key)
	parentDir := filepath.Dir(filepath.Dir(path))
	symlinkDir := filepath.Join(engine.root, filepath.Base(parentDir))

	outsideDir := filepath.Join(root, "inside-target")
	if err := os.MkdirAll(outsideDir, 0750); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideDir, symlinkDir); err != nil {
		if errors.Is(err, os.ErrPermission) {
			t.Skipf("symlink is unavailable: %v", err)
		}
		t.Fatalf("Symlink() error = %v", err)
	}

	_, err = engine.Put(
		context.Background(),
		key,
		storage.ObjectMetadata{},
		strings.NewReader("new object"),
	)
	if err == nil {
		t.Errorf("Put() expected error for symlink parent directory")
	}

	entries, err := os.ReadDir(outsideDir)
	if err != nil {
		t.Fatalf("ReadDir(outside) error = %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("Put() created files outside storage: %v", entries)
	}

	info, err := os.Lstat(symlinkDir)
	if err != nil {
		t.Fatalf("Lstat(symlink directory) error = %v", err)
	}
	if info.Mode()&os.ModeSymlink == 0 {
		t.Fatal("parent directory is no longer a symlink")
	}
}
func TestGetRejectsSymlinkAtObjectParentDirectory(t *testing.T) {
	root := t.TempDir()

	engine, err := newTestEngine(t, root)
	if err != nil {
		t.Fatal(err)
	}

	key := "get-parent-directory-symlink-test"
	path := engine.objectPath(key)
	parentDir := filepath.Dir(filepath.Dir(path))
	symlinkDir := filepath.Join(engine.root, filepath.Base(parentDir))
	outsideDir := filepath.Join(root, "inside-target")
	outsideObjectDir := filepath.Join(outsideDir, filepath.Base(filepath.Dir(path)))
	targetPath := filepath.Join(outsideObjectDir, filepath.Base(path))
	targetContent := []byte("outside secret data")
	metadata := objectMetadata{
		Version:      metadataVersion,
		Key:          key,
		Filename:     "secret.txt",
		ContentType:  "text/plain",
		Size:         int64(len(targetContent)),
		Checksum:     fmt.Sprintf("%x", sha256.Sum256(targetContent)),
		LastModified: time.Now().UTC(),
	}
	if err := os.MkdirAll(outsideObjectDir, 0750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(targetPath, targetContent, 0600); err != nil {
		t.Fatal(err)
	}
	if err := writeMetadata(metadataPath(targetPath), metadata); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideDir, symlinkDir); err != nil {
		if errors.Is(err, os.ErrPermission) {
			t.Skipf("symlink is unavailable: %v", err)
		}
		t.Fatalf("Symlink() error = %v", err)
	}
	reader, _, err := engine.Get(context.Background(), key)
	if err == nil {
		if reader != nil {
			reader.Close()
		}
		t.Fatal("expected Get to reject symlink parent directory")
	}
}
func TestStatRejectsSymlinkAtObjectParentDirectory(t *testing.T) {
	root := t.TempDir()
	engine, err := newTestEngine(t, root)
	if err != nil {
		t.Fatal(err)
	}

	key := "stat-parent-directory-symlink-test"
	path := engine.objectPath(key)
	parentDir := filepath.Dir(filepath.Dir(path))
	symlinkDir := filepath.Join(engine.root, filepath.Base(parentDir))
	outsideDir := filepath.Join(root, "inside-target")
	outsideObjectDir := filepath.Join(outsideDir, filepath.Base(filepath.Dir(path)))

	if err := os.MkdirAll(outsideObjectDir, 0750); err != nil {
		t.Fatal(err)
	}

	targetPath := filepath.Join(outsideObjectDir, filepath.Base(path))
	if err := os.WriteFile(targetPath, []byte("outside object"), 0600); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(outsideDir, symlinkDir); err != nil {
		if errors.Is(err, os.ErrPermission) {
			t.Skipf("symlink is unavailable: %v", err)
		}
		t.Fatalf("Symlink() error = %v", err)
	}

	_, err = engine.Stat(context.Background(), key)
	if err == nil {
		t.Fatal("expected Stat to reject symlink parent directory")
	}
}
func TestDeleteRejectsSymlinkAtObjectParentDirectory(t *testing.T) {
	root := t.TempDir()
	engine, err := newTestEngine(t, root)
	if err != nil {
		t.Fatal(err)
	}

	key := "delete-parent-directory-symlink-test"
	path := engine.objectPath(key)
	parentDir := filepath.Dir(filepath.Dir(path))
	symlinkDir := filepath.Join(engine.root, filepath.Base(parentDir))
	outsideDir := filepath.Join(root, "inside-target")
	outsideObjectDir := filepath.Join(outsideDir, filepath.Base(filepath.Dir(path)))

	if err := os.MkdirAll(outsideObjectDir, 0750); err != nil {
		t.Fatal(err)
	}

	targetPath := filepath.Join(outsideObjectDir, filepath.Base(path))
	targetContent := []byte("outside object")

	if err := os.WriteFile(targetPath, targetContent, 0600); err != nil {
		t.Fatal(err)
	}

	metadata := objectMetadata{
		Version:      metadataVersion,
		Key:          key,
		Filename:     "outside.txt",
		ContentType:  "text/plain",
		Size:         int64(len(targetContent)),
		Checksum:     fmt.Sprintf("%x", sha256.Sum256(targetContent)),
		LastModified: time.Now().UTC(),
	}

	metaPath := metadataPath(targetPath)
	if err := writeMetadata(metaPath, metadata); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(outsideDir, symlinkDir); err != nil {
		if errors.Is(err, os.ErrPermission) {
			t.Skipf("symlink is unavailable: %v", err)
		}
		t.Fatalf("Symlink() error = %v", err)
	}

	deleteErr := engine.Delete(context.Background(), key)

	// Verify that the external object still exists.
	data, err := os.ReadFile(targetPath)
	if err != nil {
		t.Fatalf("external object was deleted: %v", err)
	}
	if string(data) != string(targetContent) {
		t.Fatalf("external object was modified: %q", data)
	}

	// Verify that the external metadata still exists.
	if _, err := os.Lstat(metaPath); err != nil {
		t.Fatalf("external metadata was deleted or modified: %v", err)
	}

	// Verify that Delete rejected the symlink parent directory.
	if !errors.Is(deleteErr, storage.ErrInvalidObjectFile) {
		t.Fatalf("expected ErrInvalidObjectFile, got: %v", deleteErr)
	}
}
func TestDeleteIfUploadIDRejectsSymlinkAtObjectParentDirectory(t *testing.T) {
	root := t.TempDir()
	engine, err := newTestEngine(t, root)
	if err != nil {
		t.Fatal(err)
	}

	key := "delete-if-upload-id-parent-symlink-test"
	path := engine.objectPath(key)
	parentDir := filepath.Dir(filepath.Dir(path))
	symlinkDir := filepath.Join(engine.root, filepath.Base(parentDir))

	outsideDir := filepath.Join(root, "inside-target")
	outsideObjectDir := filepath.Join(outsideDir, filepath.Base(filepath.Dir(path)))

	if err := os.MkdirAll(outsideObjectDir, 0750); err != nil {
		t.Fatal(err)
	}

	targetPath := filepath.Join(outsideObjectDir, filepath.Base(path))
	targetContent := []byte("outside object")

	if err := os.WriteFile(targetPath, targetContent, 0600); err != nil {
		t.Fatal(err)
	}

	metadata := objectMetadata{
		Version:      metadataVersion,
		Key:          key,
		Filename:     "outside.txt",
		ContentType:  "text/plain",
		Size:         int64(len(targetContent)),
		Checksum:     fmt.Sprintf("%x", sha256.Sum256(targetContent)),
		LastModified: time.Now().UTC(),
		UploadID:     "upload-parent-symlink-test",
	}

	metaPath := metadataPath(targetPath)
	if err := writeMetadata(metaPath, metadata); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(outsideDir, symlinkDir); err != nil {
		if errors.Is(err, os.ErrPermission) {
			t.Skipf("symlink is unavailable: %v", err)
		}
		t.Fatalf("Symlink() error = %v", err)
	}

	deleteErr := engine.DeleteIfUploadID(
		context.Background(),
		key,
		"upload-parent-symlink-test",
	)

	// Verify external object remains unchanged.
	data, err := os.ReadFile(targetPath)
	if err != nil {
		t.Fatalf("external object was deleted: %v", err)
	}
	if string(data) != string(targetContent) {
		t.Fatalf("external object was modified: %q", data)
	}

	// Verify external metadata remains.
	if _, err := os.Lstat(metaPath); err != nil {
		t.Fatalf("external metadata was deleted: %v", err)
	}

	if !errors.Is(deleteErr, storage.ErrInvalidObjectFile) {
		t.Fatalf("expected ErrInvalidObjectFile, got: %v", deleteErr)
	}
}
func TestNewRejectsSymlinkAtParentDirectoryDuringRecovery(t *testing.T) {
	root := t.TempDir()
	objectDir := filepath.Join(root, "objects")

	if err := os.MkdirAll(objectDir, 0750); err != nil {
		t.Fatalf("MkdirAll() error = %v", err)
	}

	const hash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

	targetDir := filepath.Join(root, "recovery-target")
	targetSubDir := filepath.Join(targetDir, "aa")

	if err := os.MkdirAll(targetSubDir, 0750); err != nil {
		t.Fatalf("MkdirAll(target) error = %v", err)
	}

	tombstonePath := filepath.Join(
		targetSubDir,
		hash+".deleting",
	)

	const tombstoneContent = "recovery tombstone"

	if err := os.WriteFile(
		tombstonePath,
		[]byte(tombstoneContent),
		0600,
	); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}

	symlinkPath := filepath.Join(objectDir, "aa")

	if err := os.Symlink(targetDir, symlinkPath); err != nil {
		if errors.Is(err, os.ErrPermission) {
			t.Skipf("symlink is unavailable: %v", err)
		}
		t.Fatalf("Symlink() error = %v", err)
	}

	engine, err := New(root)
	if err == nil {
		if engine != nil {
			_ = engine.Close()
		}
		t.Fatal("New() expected an error for symlink parent directory")
	}

	info, err := os.Lstat(symlinkPath)
	if err != nil {
		t.Fatalf("Lstat(symlink) error = %v", err)
	}
	if info.Mode()&os.ModeSymlink == 0 {
		t.Fatal("parent path is no longer a symlink")
	}

	data, err := os.ReadFile(tombstonePath)
	if err != nil {
		t.Fatalf("ReadFile(tombstone) error = %v", err)
	}
	if string(data) != tombstoneContent {
		t.Fatalf("tombstone content changed: got %q", string(data))
	}
}
func TestNewRejectsSymlinkAtStorageRootParent(t *testing.T) {
	root := t.TempDir()

	realStorageRoot := filepath.Join(root, "real-storage")
	if err := os.MkdirAll(realStorageRoot, 0750); err != nil {
		t.Fatalf("MkdirAll() error = %v", err)
	}

	symlinkRoot := filepath.Join(root, "storage-link")
	if err := os.Symlink(realStorageRoot, symlinkRoot); err != nil {
		if errors.Is(err, os.ErrPermission) {
			t.Skipf("symlink is unavailable: %v", err)
		}
		t.Fatalf("Symlink() error = %v", err)
	}

	engine, err := New(filepath.Join(symlinkRoot, "data"))
	if err == nil {
		if engine != nil {
			_ = engine.Close()
		}
		t.Fatal("New() expected an error for symlink in storage root path")
	}

	info, err := os.Lstat(symlinkRoot)
	if err != nil {
		t.Fatalf("Lstat(symlinkRoot) error = %v", err)
	}
	if info.Mode()&os.ModeSymlink == 0 {
		t.Fatal("storage root parent is no longer a symlink")
	}

	objectsPath := filepath.Join(realStorageRoot, "data", "objects")
	if _, err := os.Lstat(objectsPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected objects directory not to be created, Lstat error = %v", err)
	}
}
func TestNewRejectsEmptyRoot(t *testing.T) {
	engine, err := New("")
	if engine != nil {
		_ = engine.Close()
		t.Fatal("New() returned a non-nil engine for empty root")
	}
	if !errors.Is(err, storage.ErrInvalidEngine) {
		t.Fatalf("expected ErrInvalidEngine, got %v", err)
	}
}
func TestNewAcceptsRelativeRoot(t *testing.T) {
	workingDir := t.TempDir()
	previousDir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(workingDir); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := os.Chdir(previousDir); err != nil {
			t.Errorf("restore working directory: %v", err)
		}
	}()
	// _, err := newTestEngine(t, root)
	_, err1 := newTestEngine(t, filepath.Join("relative-storage"))
	if err1 != nil {
		t.Fatalf("New() with relative root failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(workingDir, "relative-storage", "objects")); err != nil {
		t.Fatalf("expected objects directory: %v", err)
	}
}
func TestNewCreatesObjectsDirectory(t *testing.T) {
	root := filepath.Join(t.TempDir(), "new-storage")

	_, err := newTestEngine(t, root)
	if err != nil {
		t.Fatalf("New() error: %v", err)
	}
	info, err := os.Stat(filepath.Join(root, "objects"))
	if err != nil {
		t.Fatalf("objects directory was not created: %v", err)
	}
	if !info.IsDir() {
		t.Fatal("objects path is not a directory")
	}
}

func TestNewRejectsFileInStorageRootParent(t *testing.T) {
	root := filepath.Join(t.TempDir(), "storage-file")
	content := []byte("this is a regular file")

	if err := os.WriteFile(root, content, 0600); err != nil {
		t.Fatalf("WriteFile() error: %v", err)
	}

	engine, err := New(filepath.Join(root, "data"))
	if err == nil {
		if engine != nil {
			_ = engine.Close()
		}
		t.Fatal("New() expected an error when storage root parent is a file")
	}

	actual, readErr := os.ReadFile(root)
	if readErr != nil {
		t.Fatalf("storage parent file is missing: %v", readErr)
	}
	if !bytes.Equal(actual, content) {
		t.Fatal("storage parent file content was modified")
	}

	objectsPath := filepath.Join(root, "data", "objects")
	if _, err := os.Lstat(objectsPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected objects directory not to exist, Lstat error = %v", err)
	}
}
