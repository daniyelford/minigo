package disk

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"minigo/pkg/storage"
)

const metadataVersion = 1

type Engine struct {
	root          string
	fsRoot        *os.Root
	mu            sync.Mutex
	removeFile    func(string) error
	renameFile    func(string, string) error
	closeOnce     sync.Once
	closeErr      error
	lifecycleMu   sync.Mutex
	lifecycleCond *sync.Cond
	activeOps     int
	closing       bool
}

// Object paths are derived from SHA256(key).
// User-controlled keys never become filesystem paths.
func New(root string) (*Engine, error) {
	if strings.TrimSpace(root) == "" {
		return nil, storage.ErrInvalidEngine
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("resolve storage path: %w", err)
	}
	objectDir := filepath.Join(abs, "objects")
	if err := validateStorageRootPath(objectDir); err != nil {
		return nil, fmt.Errorf("validate storage path: %w", err)
	}
	if err := os.MkdirAll(objectDir, 0750); err != nil {
		return nil, fmt.Errorf("create storage directory: %w", err)
	}

	info, err := os.Lstat(objectDir)
	if err != nil {
		return nil, fmt.Errorf("inspect storage directory: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("invalid storage directory: %s", objectDir)
	}

	fsRoot, err := os.OpenRoot(objectDir)
	if err != nil {
		return nil, fmt.Errorf("open storage root: %w", err)
	}

	if err := recoverDeletionTombstones(objectDir); err != nil {
		_ = fsRoot.Close()
		return nil, fmt.Errorf("recover interrupted deletions: %w", err)
	}
	engine := &Engine{
		root:   objectDir,
		fsRoot: fsRoot,
	}

	engine.lifecycleCond = sync.NewCond(&engine.lifecycleMu)

	return engine, nil
}
func (e *Engine) beginOperation() error {
	if e == nil {
		return storage.ErrInvalidEngine
	}

	e.lifecycleMu.Lock()
	defer e.lifecycleMu.Unlock()

	if e.closing || e.fsRoot == nil {
		return storage.ErrInvalidEngine
	}

	e.activeOps++
	return nil
}
func (e *Engine) endOperation() {
	e.lifecycleMu.Lock()
	defer e.lifecycleMu.Unlock()

	e.activeOps--

	if e.closing && e.activeOps == 0 {
		e.lifecycleCond.Broadcast()
	}
}
func (e *Engine) removeWithinRoot(relativePath, absolutePath string) error {
	if e == nil || e.fsRoot == nil {
		return storage.ErrInvalidEngine
	}

	if e.removeFile != nil {
		if err := e.removeFile(absolutePath); err != nil {
			return err
		}
	}

	return e.fsRoot.Remove(relativePath)
}
func (e *Engine) renameWithinRoot(
	oldRelativePath, newRelativePath string,
	oldAbsolutePath, newAbsolutePath string,
) error {
	if e == nil || e.fsRoot == nil {
		return storage.ErrInvalidEngine
	}

	if e.renameFile != nil {
		if err := e.renameFile(oldAbsolutePath, newAbsolutePath); err != nil {
			return err
		}
	}

	return e.fsRoot.Rename(oldRelativePath, newRelativePath)
}
func (e *Engine) objectFileExists(relativePath string) (bool, error) {
	if e == nil || e.fsRoot == nil {
		return false, storage.ErrInvalidEngine
	}

	info, err := e.fsRoot.Lstat(relativePath)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, errors.Join(
			storage.ErrInvalidObjectFile,
			fmt.Errorf("inspect object path: %w", err),
		)
	}
	if !info.Mode().IsRegular() {
		return false, storage.ErrInvalidObjectFile
	}

	return true, nil
}
func (e *Engine) Close() error {
	if e == nil {
		return nil
	}

	e.closeOnce.Do(func() {
		e.lifecycleMu.Lock()
		defer e.lifecycleMu.Unlock()

		e.closing = true

		for e.activeOps > 0 {
			e.lifecycleCond.Wait()
		}

		if e.fsRoot != nil {
			e.closeErr = e.fsRoot.Close()
		}
	})

	return e.closeErr
}
func (e *Engine) objectPath(key string) string {
	sum := sha256.Sum256([]byte(key))
	hash := hex.EncodeToString(sum[:])
	return filepath.Join(e.root, hash[:2], hash[2:4], hash)
}
func (e *Engine) Put(
	ctx context.Context,
	key string,
	metadata storage.ObjectMetadata,
	source io.Reader,
) (storage.ObjectInfo, error) {
	var result storage.ObjectInfo

	if err := storage.ValidateKey(key); err != nil {
		return result, err
	}

	if ctx == nil || source == nil {
		return result, storage.ErrInvalidEngine
	}

	if err := ctx.Err(); err != nil {
		return result, err
	}
	if err := e.beginOperation(); err != nil {
		return result, err
	}
	defer e.endOperation()
	path := e.objectPath(key)

	relativePath, err := filepath.Rel(e.root, filepath.Dir(path))
	if err != nil {
		return result, fmt.Errorf("resolve object directory: %w", err)
	}

	if err := e.fsRoot.MkdirAll(relativePath, 0750); err != nil {
		return result, fmt.Errorf("create object directory: %w", err)
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	for _, tombstone := range []string{
		tombstonePath(path),
		tombstoneMetadataPath(path),
	} {
		tombstoneRelativePath, err := filepath.Rel(e.root, tombstone)
		if err != nil {
			return result, fmt.Errorf("resolve deletion tombstone path: %w", err)
		}

		_, err = e.fsRoot.Lstat(tombstoneRelativePath)
		if err == nil {
			return result, storage.ErrObjectDeletionPending
		}
		if !errors.Is(err, os.ErrNotExist) {
			return result, fmt.Errorf("check deletion tombstone: %w", err)
		}
	}
	objectRelativePath := filepath.Join(relativePath, filepath.Base(path))
	exists, err := e.objectFileExists(objectRelativePath)
	if err != nil {
		return result, err
	}
	if exists {
		return result, storage.ErrObjectAlreadyExists
	}

	temp, tempPath, err := e.createTemp(relativePath, ".upload-*")
	if err != nil {
		return result, fmt.Errorf("create temporary object: %w", err)
	}

	defer e.fsRoot.Remove(tempPath)

	hash := sha256.New()

	size, err := io.Copy(
		io.MultiWriter(temp, hash),
		&contextReader{ctx: ctx, src: source},
	)
	if err != nil {
		temp.Close()
		return result, fmt.Errorf("write object: %w", err)
	}

	if err := ctx.Err(); err != nil {
		temp.Close()
		return result, err
	}

	if err := temp.Sync(); err != nil {
		temp.Close()
		return result, fmt.Errorf("sync object: %w", err)
	}

	if err := temp.Close(); err != nil {
		return result, fmt.Errorf("close object: %w", err)
	}

	checksum := hex.EncodeToString(hash.Sum(nil))

	if err := e.fsRoot.Rename(tempPath, filepath.Join(
		relativePath,
		filepath.Base(path),
	)); err != nil {
		return result, fmt.Errorf("commit object: %w", err)
	}

	fileInfo, err := e.fsRoot.Stat(objectRelativePath)
	if err != nil {
		_ = e.fsRoot.Remove(objectRelativePath)
		return result, fmt.Errorf("stat committed object: %w", err)
	}
	filename := strings.TrimSpace(metadata.Filename)
	if filename == "" {
		filename = filepath.Base(key)
	}

	contentType := strings.TrimSpace(metadata.ContentType)
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	result = storage.ObjectInfo{
		Key:          key,
		Filename:     filename,
		ContentType:  contentType,
		Size:         size,
		Checksum:     checksum,
		LastModified: fileInfo.ModTime().UTC(),
	}

	objectMeta := objectMetadata{
		Version:      metadataVersion,
		Key:          result.Key,
		Filename:     result.Filename,
		ContentType:  result.ContentType,
		Size:         result.Size,
		Checksum:     result.Checksum,
		LastModified: result.LastModified,
		UploadID:     metadata.UploadID,
	}

	metadataRelativePath := objectRelativePath + ".meta"

	if err := e.writeMetadata(metadataRelativePath, objectMeta); err != nil {
		_ = e.fsRoot.Remove(objectRelativePath)
		return storage.ObjectInfo{}, fmt.Errorf("write object metadata: %w", err)
	}

	return result, nil
}
func (e *Engine) writeMetadata(
	relativePath string,
	metadata objectMetadata,
) error {
	if e == nil || e.fsRoot == nil {
		return storage.ErrInvalidEngine
	}

	dir := filepath.Dir(relativePath)

	temp, tempPath, err := e.createTemp(dir, ".metadata-*")
	if err != nil {
		return fmt.Errorf("create temporary metadata: %w", err)
	}
	defer e.fsRoot.Remove(tempPath)

	if err := json.NewEncoder(temp).Encode(metadata); err != nil {
		temp.Close()
		return fmt.Errorf("encode metadata: %w", err)
	}

	if err := temp.Sync(); err != nil {
		temp.Close()
		return fmt.Errorf("sync metadata: %w", err)
	}

	if err := temp.Close(); err != nil {
		return fmt.Errorf("close metadata: %w", err)
	}

	if err := e.fsRoot.Rename(tempPath, relativePath); err != nil {
		return fmt.Errorf("commit metadata: %w", err)
	}

	return nil
}
func (e *Engine) readMetadata(
	relativePath string,
	expectedKey string,
) (objectMetadata, error) {
	var metadata objectMetadata

	if e == nil || e.fsRoot == nil {
		return metadata, storage.ErrInvalidEngine
	}

	data, err := e.fsRoot.ReadFile(relativePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return metadata, storage.ErrCorruptMetadata
		}
		if strings.Contains(err.Error(), "path escapes from parent") {
			return metadata, errors.Join(
				storage.ErrInvalidObjectFile,
				fmt.Errorf("read metadata: %w", err),
			)
		}

		return metadata, fmt.Errorf("read metadata: %w", err)
	}

	if err := json.Unmarshal(data, &metadata); err != nil {
		return metadata, fmt.Errorf("%w: %v", storage.ErrCorruptMetadata, err)
	}

	if metadata.Version != metadataVersion ||
		metadata.Key != expectedKey ||
		metadata.Size < 0 ||
		len(metadata.Checksum) != sha256.Size*2 ||
		metadata.LastModified.IsZero() {
		return objectMetadata{}, storage.ErrCorruptMetadata
	}

	if _, err := hex.DecodeString(metadata.Checksum); err != nil {
		return objectMetadata{}, storage.ErrCorruptMetadata
	}

	if strings.TrimSpace(metadata.Filename) == "" {
		metadata.Filename = filepath.Base(expectedKey)
	}

	if strings.TrimSpace(metadata.ContentType) == "" {
		metadata.ContentType = "application/octet-stream"
	}

	return metadata, nil
}
func (e *Engine) Get(
	ctx context.Context,
	key string,
) (io.ReadCloser, storage.ObjectInfo, error) {
	var result storage.ObjectInfo
	if err := storage.ValidateKey(key); err != nil {
		return nil, result, err
	}
	if ctx == nil {
		return nil, result, storage.ErrInvalidEngine
	}

	if err := ctx.Err(); err != nil {
		return nil, result, err
	}
	if err := e.beginOperation(); err != nil {
		return nil, result, err
	}

	operationActive := true
	defer func() {
		if operationActive {
			e.endOperation()
		}
	}()
	if e == nil || e.fsRoot == nil {
		return nil, result, storage.ErrInvalidEngine
	}

	path := e.objectPath(key)

	relativePath, err := filepath.Rel(e.root, path)
	if err != nil {
		return nil, result, fmt.Errorf("resolve object path: %w", err)
	}

	file, err := e.fsRoot.Open(relativePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, result, storage.ErrObjectNotFound
		}

		if errors.Is(err, os.ErrPermission) {
			return nil, result, storage.ErrInvalidObjectFile
		}

		return nil, result, fmt.Errorf("open object: %w", err)
	}

	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, result, fmt.Errorf("stat object: %w", err)
	}

	if !info.Mode().IsRegular() {
		file.Close()
		return nil, result, storage.ErrInvalidObjectFile
	}

	metadata, err := e.readMetadata(relativePath+".meta", key)
	if err != nil {
		file.Close()
		return nil, result, err
	}

	if info.Size() != metadata.Size {
		file.Close()
		return nil, result, storage.ErrCorruptMetadata
	}

	result = storage.ObjectInfo{
		Key:          metadata.Key,
		Filename:     metadata.Filename,
		ContentType:  metadata.ContentType,
		Size:         metadata.Size,
		Checksum:     metadata.Checksum,
		LastModified: metadata.LastModified,
	}
	operationActive = false
	return &contextReadCloser{
		ctx:    ctx,
		file:   file,
		engine: e,
	}, result, nil
}
func (e *Engine) Delete(
	ctx context.Context,
	key string,
) error {
	if err := storage.ValidateKey(key); err != nil {
		return err
	}

	if ctx == nil {
		return storage.ErrInvalidEngine
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	if err := e.beginOperation(); err != nil {
		return err
	}
	defer e.endOperation()
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}

	path := e.objectPath(key)
	metaPath := metadataPath(path)

	objectTombstone := tombstonePath(path)
	metaTombstone := tombstoneMetadataPath(path)

	objectRelativePath, err := filepath.Rel(e.root, path)
	if err != nil {
		return fmt.Errorf("resolve object path: %w", err)
	}

	exists, err := e.objectFileExists(objectRelativePath)
	if err != nil {
		return err
	}
	if !exists {
		return storage.ErrObjectNotFound
	}

	for _, tombstone := range []string{
		objectTombstone,
		metaTombstone,
	} {
		relativePath, err := filepath.Rel(e.root, tombstone)
		if err != nil {
			return fmt.Errorf("resolve deletion tombstone path: %w", err)
		}

		_, err = e.fsRoot.Lstat(relativePath)
		if err == nil {
			return fmt.Errorf("delete recovery conflict: tombstone already exists: %s", tombstone)
		}
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("check deletion tombstone: %w", err)
		}
	}

	// Phase 1: Move the object to its tombstone path.
	objectTombstoneRelativePath, err := filepath.Rel(e.root, objectTombstone)
	if err != nil {
		return fmt.Errorf("resolve object tombstone path: %w", err)
	}

	if err := e.renameWithinRoot(
		objectRelativePath,
		objectTombstoneRelativePath,
		path,
		objectTombstone,
	); err != nil {
		return fmt.Errorf("rename object to tombstone: %w", err)
	}

	// Phase 2: Move metadata to its tombstone path.
	metaRelativePath, err := filepath.Rel(e.root, metaPath)
	if err != nil {
		return fmt.Errorf("resolve metadata path: %w", err)
	}

	metaTombstoneRelativePath, err := filepath.Rel(e.root, metaTombstone)
	if err != nil {
		return fmt.Errorf("resolve metadata tombstone path: %w", err)
	}

	if err := e.renameWithinRoot(
		metaRelativePath,
		metaTombstoneRelativePath,
		metaPath,
		metaTombstone,
	); err != nil {
		rollbackErr := e.renameWithinRoot(
			objectTombstoneRelativePath,
			objectRelativePath,
			objectTombstone,
			path,
		)
		if rollbackErr != nil {
			return errors.Join(
				fmt.Errorf("rename metadata to tombstone: %w", err),
				fmt.Errorf("rollback object rename: %w", rollbackErr),
			)
		}

		return fmt.Errorf("rename metadata to tombstone: %w", err)
	}

	if err := e.removeWithinRoot(
		objectTombstoneRelativePath,
		objectTombstone,
	); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove object tombstone: %w", err)
	}

	if err := e.removeWithinRoot(
		metaTombstoneRelativePath,
		metaTombstone,
	); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove metadata tombstone: %w", err)
	}

	return nil
}
func (e *Engine) Stat(
	ctx context.Context,
	key string,
) (storage.ObjectInfo, error) {
	var result storage.ObjectInfo

	if err := storage.ValidateKey(key); err != nil {
		return result, err
	}

	if ctx == nil {
		return result, storage.ErrInvalidEngine
	}

	if err := ctx.Err(); err != nil {
		return result, err
	}
	if err := e.beginOperation(); err != nil {
		return result, err
	}
	defer e.endOperation()

	path := e.objectPath(key)

	relativePath, err := filepath.Rel(e.root, path)
	if err != nil {
		return result, fmt.Errorf("resolve object path: %w", err)
	}

	file, err := e.fsRoot.Open(relativePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return result, storage.ErrObjectNotFound
		}
		if strings.Contains(err.Error(), "path escapes from parent") {
			return result, errors.Join(
				storage.ErrInvalidObjectFile,
				fmt.Errorf("open object: %w", err),
			)
		}

		return result, fmt.Errorf("open object: %w", err)
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return result, fmt.Errorf("stat object: %w", err)
	}

	if !info.Mode().IsRegular() {
		return result, storage.ErrInvalidObjectFile
	}

	metadata, err := e.readMetadata(relativePath+".meta", key)
	if err != nil {
		return result, err
	}

	if info.Size() != metadata.Size {
		return result, storage.ErrCorruptMetadata
	}

	return storage.ObjectInfo{
		Key:          metadata.Key,
		Filename:     metadata.Filename,
		ContentType:  metadata.ContentType,
		Size:         metadata.Size,
		Checksum:     metadata.Checksum,
		LastModified: metadata.LastModified,
	}, nil
}
func (r *contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}

	return r.src.Read(p)
}
func (e *Engine) DeleteIfUploadID(
	ctx context.Context,
	key string,
	uploadID string,
) error {
	if err := storage.ValidateKey(key); err != nil {
		return err
	}

	if ctx == nil {
		return storage.ErrInvalidEngine
	}

	if strings.TrimSpace(uploadID) == "" {
		return storage.ErrInvalidUploadID
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	if err := e.beginOperation(); err != nil {
		return err
	}
	defer e.endOperation()
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}

	path := e.objectPath(key)
	metaPath := metadataPath(path)

	objectTombstone := tombstonePath(path)
	metaTombstone := tombstoneMetadataPath(path)

	metaRelativePath, err := filepath.Rel(e.root, metaPath)
	if err != nil {
		return fmt.Errorf("resolve metadata path: %w", err)
	}

	metadata, err := e.readMetadata(metaRelativePath, key)
	if err != nil {
		return err
	}

	if metadata.UploadID != uploadID {
		return storage.ErrUploadIDMismatch
	}

	objectRelativePath, err := filepath.Rel(e.root, path)
	if err != nil {
		return fmt.Errorf("resolve object path: %w", err)
	}

	exists, err := e.objectFileExists(objectRelativePath)
	if err != nil {
		return err
	}
	if !exists {
		return storage.ErrObjectNotFound
	}

	for _, tombstone := range []string{
		objectTombstone,
		metaTombstone,
	} {
		relativePath, err := filepath.Rel(e.root, tombstone)
		if err != nil {
			return fmt.Errorf("resolve deletion tombstone path: %w", err)
		}

		_, err = e.fsRoot.Lstat(relativePath)
		if err == nil {
			return fmt.Errorf("delete recovery conflict: tombstone already exists: %s", tombstone)
		}
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("check deletion tombstone: %w", err)
		}
	}

	objectTombstoneRelativePath, err := filepath.Rel(e.root, objectTombstone)
	if err != nil {
		return fmt.Errorf("resolve object tombstone path: %w", err)
	}

	if err := e.renameWithinRoot(
		objectRelativePath,
		objectTombstoneRelativePath,
		path,
		objectTombstone,
	); err != nil {
		return fmt.Errorf("rename object to tombstone: %w", err)
	}
	metaTombstoneRelativePath, err := filepath.Rel(e.root, metaTombstone)
	if err != nil {
		return fmt.Errorf("resolve metadata tombstone path: %w", err)
	}

	if err := e.renameWithinRoot(
		metaRelativePath,
		metaTombstoneRelativePath,
		metaPath,
		metaTombstone,
	); err != nil {
		rollbackErr := e.renameWithinRoot(
			objectTombstoneRelativePath,
			objectRelativePath,
			objectTombstone,
			path,
		)
		if rollbackErr != nil {
			return errors.Join(
				fmt.Errorf("rename metadata to tombstone: %w", err),
				fmt.Errorf("rollback object rename: %w", rollbackErr),
			)
		}

		return fmt.Errorf("rename metadata to tombstone: %w", err)
	}
	if err := e.removeWithinRoot(
		objectTombstoneRelativePath,
		objectTombstone,
	); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove object tombstone: %w", err)
	}

	if err := e.removeWithinRoot(
		metaTombstoneRelativePath,
		metaTombstone,
	); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove metadata tombstone: %w", err)
	}

	return nil
}
func (e *Engine) createTemp(dir, pattern string) (*os.File, string, error) {
	if e == nil || e.fsRoot == nil {
		return nil, "", storage.ErrInvalidEngine
	}

	if dir == "" {
		dir = "."
	}

	prefix, ok := strings.CutSuffix(pattern, "*")
	if !ok || prefix == "" {
		return nil, "", fmt.Errorf("invalid temporary file pattern: %s", pattern)
	}

	const maxAttempts = 100

	for range maxAttempts {
		var randomBytes [16]byte
		if _, err := rand.Read(randomBytes[:]); err != nil {
			return nil, "", fmt.Errorf("generate temporary file name: %w", err)
		}

		name := prefix + hex.EncodeToString(randomBytes[:])
		relativePath := filepath.Join(dir, name)

		file, err := e.fsRoot.OpenFile(
			relativePath,
			os.O_WRONLY|os.O_CREATE|os.O_EXCL,
			0600,
		)
		if err != nil {
			if errors.Is(err, os.ErrExist) {
				continue
			}
			return nil, "", fmt.Errorf("create temporary file: %w", err)
		}

		return file, relativePath, nil
	}

	return nil, "", fmt.Errorf("create temporary file: maximum attempts exceeded")
}

var _ storage.Engine = (*Engine)(nil)
