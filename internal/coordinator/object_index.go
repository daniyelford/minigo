package coordinator

import (
	"encoding/json"
	"errors"
	"fmt"
	"minigo/internal/internalErrors"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

var ErrObjectIndexCorrupt = errors.New("object index is corrupted")

type objectIndex struct {
	Version int                     `json:"version"`
	Objects map[string]objectRecord `json:"objects"`
}

const objectIndexVersion = 1

func loadObjectIndex(path string) (map[string]objectRecord, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return make(map[string]objectRecord), nil
		}
		return nil, fmt.Errorf("read object index: %w", err)
	}

	var index objectIndex

	if err := json.Unmarshal(data, &index); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrObjectIndexCorrupt, err)
	}

	if index.Version != objectIndexVersion || index.Objects == nil {
		return nil, ErrObjectIndexCorrupt
	}

	for key, record := range index.Objects {
		if key == "" ||
			record.Info.Key != key ||
			record.NodeID == "" ||
			record.Info.Size < 0 ||
			len(record.Info.Checksum) != 64 {
			return nil, fmt.Errorf(
				"%w: invalid record for key %q",
				ErrObjectIndexCorrupt,
				key,
			)
		}

		// Legacy records without a status are treated as active.
		if record.Status == "" {
			record.Status = ObjectStatusActive
		}

		if record.Status != ObjectStatusActive &&
			record.Status != ObjectStatusDeleting {
			return nil, fmt.Errorf(
				"%w: invalid status %q for key %q",
				ErrObjectIndexCorrupt,
				record.Status,
				key,
			)
		}

		if strings.TrimSpace(record.Info.Filename) == "" {
			record.Info.Filename = filepath.Base(key)
		}

		if strings.TrimSpace(record.Info.ContentType) == "" {
			record.Info.ContentType = "application/octet-stream"
		}

		index.Objects[key] = record
	}

	return index.Objects, nil
}

func saveObjectIndex(
	path string,
	objects map[string]objectRecord,
) error {
	if path == "" {
		return errors.New("object index path is empty")
	}

	dir := filepath.Dir(path)

	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("create object index directory: %w", err)
	}

	index := objectIndex{
		Version: objectIndexVersion,
		Objects: objects,
	}

	data, err := json.MarshalIndent(index, "", "  ")
	if err != nil {
		return fmt.Errorf("encode object index: %w", err)
	}

	tempFile, err := os.CreateTemp(dir, ".objects-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary object index: %w", err)
	}

	tempPath := tempFile.Name()
	defer os.Remove(tempPath)

	if _, err := tempFile.Write(data); err != nil {
		_ = tempFile.Close()
		return fmt.Errorf("write object index: %w", err)
	}

	if err := tempFile.Sync(); err != nil {
		_ = tempFile.Close()
		return fmt.Errorf("sync object index: %w", err)
	}

	if err := tempFile.Close(); err != nil {
		return fmt.Errorf("close object index: %w", err)
	}

	if err := os.Rename(tempPath, path); err != nil {
		return fmt.Errorf("replace object index: %w", err)
	}

	return nil
}

func normalizeObjectRecordStatus(
	record objectRecord,
) (objectRecord, error) {
	if record.Status == "" {
		record.Status = ObjectStatusActive
	}

	if record.Status != ObjectStatusActive &&
		record.Status != ObjectStatusDeleting {
		return objectRecord{}, internalErrors.ErrObjectRecordInvalid
	}

	return record, nil
}

func sameObjectRecordIdentity(a, b objectRecord) bool {
	return a.Info.Key == b.Info.Key &&
		a.NodeID == b.NodeID &&
		a.UploadID == b.UploadID &&
		a.Info.Size == b.Info.Size &&
		a.Info.Checksum == b.Info.Checksum &&
		a.Info.LastModified.Equal(b.Info.LastModified) &&
		a.Info.Filename == b.Info.Filename &&
		a.Info.ContentType == b.Info.ContentType
}

func (s *Server) Store(
	key string,
	record objectRecord,
) error {
	if key == "" || record.Info.Key != key || record.NodeID == "" ||
		record.Info.Size < 0 || len(record.Info.Checksum) != 64 {
		return internalErrors.ErrObjectRecordInvalid
	}

	normalized, err := normalizeObjectRecordStatus(record)
	if err != nil {
		return err
	}
	record = normalized

	s.mu.Lock()
	defer s.mu.Unlock()

	if current, exists := s.objects[key]; exists &&
		current.Status == ObjectStatusDeleting {
		return internalErrors.ErrObjectRecordConflict
	}

	if s.objectIndexPath == "" {
		s.objects[key] = record
		return nil
	}

	next := make(map[string]objectRecord, len(s.objects)+1)

	for existingKey, existingRecord := range s.objects {
		next[existingKey] = existingRecord
	}

	next[key] = record

	if err := saveObjectIndex(s.objectIndexPath, next); err != nil {
		return err
	}

	s.objects = next

	return nil
}

// StoreIfAbsent atomically stores an object record only when the key does not exist.
func (s *Server) StoreIfAbsent(
	key string,
	record objectRecord,
) error {
	if key == "" || record.Info.Key != key || record.NodeID == "" ||
		record.Info.Size < 0 || len(record.Info.Checksum) != 64 {
		return internalErrors.ErrObjectRecordInvalid
	}

	normalized, err := normalizeObjectRecordStatus(record)
	if err != nil {
		return err
	}
	record = normalized

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.objects[key]; exists {
		return internalErrors.ErrObjectRecordAlreadyExists
	}

	if s.objectIndexPath == "" {
		s.objects[key] = record
		return nil
	}

	next := make(map[string]objectRecord, len(s.objects)+1)

	for existingKey, existingRecord := range s.objects {
		next[existingKey] = existingRecord
	}

	next[key] = record

	if err := saveObjectIndex(s.objectIndexPath, next); err != nil {
		return err
	}

	s.objects = next

	return nil
}

// Delete removes an object record from the catalog.
func (s *Server) Delete(key string) error {
	if key == "" {
		return internalErrors.ErrObjectRecordInvalid
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.objects[key]; !exists {
		return internalErrors.ErrObjectRecordNotFound
	}

	next := make(map[string]objectRecord, len(s.objects)-1)

	for existingKey, existingRecord := range s.objects {
		if existingKey == key {
			continue
		}

		next[existingKey] = existingRecord
	}

	if s.objectIndexPath != "" {
		if err := saveObjectIndex(s.objectIndexPath, next); err != nil {
			return err
		}
	}

	s.objects = next

	return nil
}

// Get returns an object record by key.
func (s *Server) Get(key string) (ObjectRecord, error) {
	if key == "" {
		return ObjectRecord{}, internalErrors.ErrObjectRecordInvalid
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	record, exists := s.objects[key]
	if !exists {
		return ObjectRecord{}, internalErrors.ErrObjectRecordNotFound
	}

	return record, nil
}

// MarkDeleting changes an object record to deleting if its identity matches
// the expected record.
func (s *Server) MarkDeleting(
	key string,
	expected ObjectRecord,
) error {
	if key == "" || expected.Info.Key != key {
		return internalErrors.ErrObjectRecordInvalid
	}

	normalized, err := normalizeObjectRecordStatus(expected)
	if err != nil {
		return err
	}
	expected = normalized

	s.mu.Lock()
	defer s.mu.Unlock()

	current, exists := s.objects[key]
	if !exists {
		return internalErrors.ErrObjectRecordNotFound
	}

	if !sameObjectRecordIdentity(current, expected) {
		return internalErrors.ErrObjectRecordConflict
	}

	if current.Status == ObjectStatusDeleting {
		return nil
	}

	next := make(map[string]objectRecord, len(s.objects))
	for existingKey, existingRecord := range s.objects {
		next[existingKey] = existingRecord
	}

	updated := current
	updated.Status = ObjectStatusDeleting
	next[key] = updated

	if s.objectIndexPath != "" {
		if err := saveObjectIndex(s.objectIndexPath, next); err != nil {
			return err
		}
	}

	s.objects = next
	return nil
}

// DeleteIfMatch removes an object record only when its identity matches
// and its status is deleting.
func (s *Server) DeleteIfMatch(
	key string,
	expected ObjectRecord,
) error {
	if key == "" || expected.Info.Key != key {
		return internalErrors.ErrObjectRecordInvalid
	}

	normalized, err := normalizeObjectRecordStatus(expected)
	if err != nil {
		return err
	}
	expected = normalized

	s.mu.Lock()
	defer s.mu.Unlock()

	current, exists := s.objects[key]
	if !exists {
		return internalErrors.ErrObjectRecordNotFound
	}

	if !sameObjectRecordIdentity(current, expected) {
		return internalErrors.ErrObjectRecordConflict
	}

	if current.Status != ObjectStatusDeleting ||
		expected.Status != ObjectStatusDeleting {
		return internalErrors.ErrObjectRecordConflict
	}

	next := make(map[string]objectRecord, len(s.objects)-1)

	for existingKey, existingRecord := range s.objects {
		if existingKey == key {
			continue
		}

		next[existingKey] = existingRecord
	}

	if s.objectIndexPath != "" {
		if err := saveObjectIndex(s.objectIndexPath, next); err != nil {
			return err
		}
	}

	s.objects = next
	return nil
}

// ListDeleting returns all object records currently marked as deleting.
// Results are sorted by object key for deterministic processing.
func (s *Server) ListDeleting() ([]ObjectRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	records := make([]ObjectRecord, 0)

	for _, record := range s.objects {
		if record.Status == ObjectStatusDeleting {
			records = append(records, record)
		}
	}

	sort.Slice(records, func(i, j int) bool {
		return records[i].Info.Key < records[j].Info.Key
	})

	return records, nil
}
