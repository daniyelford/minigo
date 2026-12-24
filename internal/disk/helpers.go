package disk

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"minigo/pkg/storage"
	"os"
	"path/filepath"
	"strings"
)

func validateStorageRootPath(path string) error {
	volume := filepath.VolumeName(path)
	current := volume + string(os.PathSeparator)

	rest := strings.TrimLeft(
		strings.TrimPrefix(path, volume),
		string(os.PathSeparator),
	)

	for _, part := range strings.Split(rest, string(os.PathSeparator)) {
		if part == "" || part == "." {
			continue
		}

		current = filepath.Join(current, part)

		info, err := os.Lstat(current)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("inspect storage path %s: %w", current, err)
		}

		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("storage path contains symlink: %s", current)
		}
		if !info.IsDir() {
			return fmt.Errorf("storage path component is not a directory: %s", current)
		}
	}

	return nil
}
func recoverDeletionTombstones(root string) error {
	return recoverDeletionTombstonesWithRemoveAndRename(
		root,
		os.Remove,
		os.Rename,
	)
}
func recoverDeletionTombstonesWithRemove(
	root string,
	removeFile func(string) error,
) error {
	return recoverDeletionTombstonesWithRemoveAndRename(
		root,
		removeFile,
		os.Rename,
	)
}
func recoverDeletionTombstonesWithRemoveAndRename(
	root string,
	removeFile func(string) error,
	renameFile func(string, string) error,
) error {
	if removeFile == nil || renameFile == nil {
		return storage.ErrInvalidEngine
	}
	var tombstones []string
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}

		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("recovery path is a symlink: %s", path)
		}
		if entry.IsDir() {
			if strings.HasSuffix(path, ".deleting") {
				return fmt.Errorf("recovery path is a directory: %s", path)
			}
			return nil
		}

		if strings.HasSuffix(path, ".deleting") {
			if !validTombstonePath(root, path) {
				return fmt.Errorf("invalid deletion tombstone path: %s", path)
			}

			tombstones = append(tombstones, path)
		}

		return nil
	})
	if err != nil {
		return fmt.Errorf("scan deletion tombstones: %w", err)
	}

	// Process object tombstones first.
	for _, objectTombstone := range tombstones {
		if strings.HasSuffix(objectTombstone, ".meta.deleting") {
			continue
		}

		objectPath := strings.TrimSuffix(objectTombstone, ".deleting")
		metaPath := metadataPath(objectPath)
		metaTombstone := tombstoneMetadataPath(objectPath)

		objectExists, err := regularFileExists(objectPath)
		if err != nil {
			return err
		}
		metaExists, err := regularFileExists(metaPath)
		if err != nil {
			return err
		}
		objectTombExists, err := regularFileExists(objectTombstone)
		if err != nil {
			return err
		}
		metaTombExists, err := regularFileExists(metaTombstone)
		if err != nil {
			return err
		}

		if !objectTombExists {
			continue
		}

		if objectExists {
			return fmt.Errorf("recovery conflict: original object and tombstone both exist: %s", objectPath)
		}

		if metaTombExists {
			if metaExists {
				return fmt.Errorf("recovery conflict: original metadata and metadata tombstone both exist: %s", metaPath)
			}

			if err := removeFile(objectTombstone); err != nil {
				return fmt.Errorf("remove object tombstone %s: %w", objectTombstone, err)
			}

			if err := removeFile(metaTombstone); err != nil {
				return fmt.Errorf("remove metadata tombstone %s: %w", metaTombstone, err)
			}

			continue
		}

		if !metaExists {
			return fmt.Errorf("ambiguous recovery state: object tombstone exists without metadata: %s", objectTombstone)
		}

		if err := renameFile(objectTombstone, objectPath); err != nil {
			return fmt.Errorf("restore object from tombstone %s: %w", objectTombstone, err)
		}
	}

	// Clean metadata tombstones left after object removal.
	for _, metaTombstone := range tombstones {
		if !strings.HasSuffix(metaTombstone, ".meta.deleting") {
			continue
		}

		objectPath := strings.TrimSuffix(metaTombstone, ".meta.deleting")
		metaPath := metadataPath(objectPath)
		objectTombstone := tombstonePath(objectPath)

		metaTombExists, err := regularFileExists(metaTombstone)
		if err != nil {
			return err
		}
		if !metaTombExists {
			continue
		}

		objectExists, err := regularFileExists(objectPath)
		if err != nil {
			return err
		}
		metaExists, err := regularFileExists(metaPath)
		if err != nil {
			return err
		}
		objectTombExists, err := regularFileExists(objectTombstone)
		if err != nil {
			return err
		}

		if objectTombExists || objectExists || metaExists {
			return fmt.Errorf("ambiguous metadata tombstone state: %s", metaTombstone)
		}

		if err := removeFile(metaTombstone); err != nil {
			return fmt.Errorf("remove metadata tombstone %s: %w", metaTombstone, err)
		}
	}

	return nil
}
func regularFileExists(path string) (bool, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("inspect recovery path %s: %w", path, err)
	}

	if !info.Mode().IsRegular() {
		return false, fmt.Errorf("recovery path is not a regular file: %s", path)
	}

	return true, nil
}
func validTombstonePath(root, path string) bool {
	relative, err := filepath.Rel(root, path)
	if err != nil {
		return false
	}

	parts := strings.Split(relative, string(os.PathSeparator))
	if len(parts) != 3 {
		return false
	}

	name := parts[2]

	if strings.HasSuffix(name, ".meta.deleting") {
		name = strings.TrimSuffix(name, ".meta.deleting")
	} else if strings.HasSuffix(name, ".deleting") {
		name = strings.TrimSuffix(name, ".deleting")
	} else {
		return false
	}

	if len(name) != sha256.Size*2 {
		return false
	}

	decoded, err := hex.DecodeString(name)
	if err != nil {
		return false
	}

	hash := hex.EncodeToString(decoded)

	return name == hash &&
		parts[0] == hash[:2] &&
		parts[1] == hash[2:4]
}
func objectFileExists(path string) (bool, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("inspect object path: %w", err)
	}
	if !info.Mode().IsRegular() {
		return false, storage.ErrInvalidObjectFile
	}
	return true, nil
}
func tombstonePath(objectPath string) string {
	return objectPath + ".deleting"
}
func tombstoneMetadataPath(objectPath string) string {
	return metadataPath(objectPath) + ".deleting"
}
func readMetadata(path, expectedKey string) (objectMetadata, error) {
	var metadata objectMetadata

	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return metadata, storage.ErrCorruptMetadata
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

	// Backward compatibility for metadata created by older versions.
	if strings.TrimSpace(metadata.Filename) == "" {
		metadata.Filename = filepath.Base(expectedKey)
	}

	if strings.TrimSpace(metadata.ContentType) == "" {
		metadata.ContentType = "application/octet-stream"
	}

	return metadata, nil
}
func writeMetadata(path string, metadata objectMetadata) error {
	temp, err := os.CreateTemp(filepath.Dir(path), ".metadata-*")
	if err != nil {
		return fmt.Errorf("create temporary metadata: %w", err)
	}

	tempPath := temp.Name()
	defer os.Remove(tempPath)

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

	if err := os.Rename(tempPath, path); err != nil {
		return fmt.Errorf("commit metadata: %w", err)
	}

	return nil
}
func metadataPath(objectPath string) string {
	return objectPath + ".meta"
}
