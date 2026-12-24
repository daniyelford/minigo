package coordinator

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"minigo/internal/internalErrors"
	"minigo/pkg/storage"
)

func TestObjectIndexSaveAndLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "coordinator", "objects.json")

	original := map[string]objectRecord{
		"documents/report.pdf": {
			Info: storage.ObjectInfo{
				Key:          "documents/report.pdf",
				Size:         1024,
				Checksum:     "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				LastModified: time.Now().UTC(),
			},
			NodeID: "node-1",
		},
	}

	if err := saveObjectIndex(path, original); err != nil {
		t.Fatalf("save object index: %v", err)
	}

	loaded, err := loadObjectIndex(path)
	if err != nil {
		t.Fatalf("load object index: %v", err)
	}

	record, exists := loaded["documents/report.pdf"]
	if !exists {
		t.Fatal("object record was not restored")
	}

	if record.NodeID != "node-1" {
		t.Fatalf("unexpected node ID: %q", record.NodeID)
	}

	if record.Info.Size != 1024 {
		t.Fatalf("unexpected object size: %d", record.Info.Size)
	}
}

func TestObjectIndexMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.json")

	objects, err := loadObjectIndex(path)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(objects) != 0 {
		t.Fatalf("expected empty index, got %d objects", len(objects))
	}
}

func TestObjectIndexCorruptFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "objects.json")

	if err := os.WriteFile(path, []byte("{invalid json"), 0644); err != nil {
		t.Fatal(err)
	}

	_, err := loadObjectIndex(path)
	if err == nil {
		t.Fatal("expected corrupt index error")
	}
}
func TestObjectIndexLegacyStatusDefaultsToActive(t *testing.T) {
	path := filepath.Join(t.TempDir(), "objects.json")

	data := `{
                "version": 1,
                "objects": {
                        "documents/legacy.pdf": {
                                "object": {
                                        "key": "documents/legacy.pdf",
                                        "size": 1024,
                                        "checksum": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                                },
                                "node_id": "node-1"
                        }
                }
        }`

	if err := os.WriteFile(path, []byte(data), 0644); err != nil {
		t.Fatalf("write legacy index: %v", err)
	}

	objects, err := loadObjectIndex(path)
	if err != nil {
		t.Fatalf("load legacy index: %v", err)
	}

	record, exists := objects["documents/legacy.pdf"]
	if !exists {
		t.Fatal("legacy object record was not loaded")
	}

	if record.Status != ObjectStatusActive {
		t.Fatalf(
			"expected legacy status %q, got %q",
			ObjectStatusActive,
			record.Status,
		)
	}
}

func TestObjectIndexRejectsUnknownStatus(t *testing.T) {
	path := filepath.Join(t.TempDir(), "objects.json")

	data := `{
                "version": 1,
                "objects": {
                        "documents/unknown.pdf": {
                                "object": {
                                        "key": "documents/unknown.pdf",
                                        "size": 1024,
                                        "checksum": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                                },
                                "node_id": "node-1",
                                "status": "unknown"
                        }
                }
        }`

	if err := os.WriteFile(path, []byte(data), 0644); err != nil {
		t.Fatalf("write index: %v", err)
	}

	_, err := loadObjectIndex(path)
	if !errors.Is(err, ErrObjectIndexCorrupt) {
		t.Fatalf(
			"expected ErrObjectIndexCorrupt, got %v",
			err,
		)
	}
}
func TestObjectCatalogDelete(t *testing.T) {
	path := filepath.Join(t.TempDir(), "objects.json")

	server := &Server{
		objects:         make(map[string]objectRecord),
		objectIndexPath: path,
	}

	key := "documents/report.pdf"

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		},
		NodeID: "node-1",
	}

	if err := server.Store(key, record); err != nil {
		t.Fatalf("store object: %v", err)
	}

	if err := server.Delete(key); err != nil {
		t.Fatalf("delete object: %v", err)
	}

	if _, err := server.Get(key); err == nil {
		t.Fatal("expected object record to be deleted")
	}

	loaded, err := loadObjectIndex(path)
	if err != nil {
		t.Fatalf("load object index: %v", err)
	}

	if _, exists := loaded[key]; exists {
		t.Fatal("deleted object still exists in persisted index")
	}
}
func TestObjectCatalogDeleteNotFound(t *testing.T) {
	server := &Server{
		objects: make(map[string]objectRecord),
	}

	err := server.Delete("missing-object")

	if !errors.Is(err, internalErrors.ErrObjectRecordNotFound) {
		t.Fatalf("expected ErrObjectRecordNotFound, got %v", err)
	}
}
func TestObjectCatalogDeletePersistenceFailure(t *testing.T) {
	dir := t.TempDir()

	key := "documents/report.pdf"

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		},
		NodeID: "node-1",
	}

	server := &Server{
		objects: map[string]objectRecord{
			key: record,
		},
		// مسیر عمداً یک پوشه موجود است تا Rename شکست بخورد.
		objectIndexPath: dir,
	}

	err := server.Delete(key)
	if err == nil {
		t.Fatal("expected persistence error")
	}

	got, err := server.Get(key)
	if err != nil {
		t.Fatalf("object record should remain in memory: %v", err)
	}

	if got.NodeID != record.NodeID {
		t.Fatalf("unexpected node ID: got %q, want %q", got.NodeID, record.NodeID)
	}
}
func TestObjectCatalogStoreInvalidRecord(t *testing.T) {
	server := &Server{
		objects: make(map[string]objectRecord),
	}

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:  "documents/report.pdf",
			Size: 1024,
		},
		NodeID: "node-1",
	}

	err := server.Store("documents/report.pdf", record)

	if !errors.Is(err, internalErrors.ErrObjectRecordInvalid) {
		t.Fatalf(
			"expected ErrObjectRecordInvalid, got %v",
			err,
		)
	}

	if len(server.objects) != 0 {
		t.Fatal("invalid record must not be stored")
	}
}
func TestObjectCatalogConcurrentAccess(t *testing.T) {
	server := &Server{
		objects: make(map[string]objectRecord),
	}

	const workers = 20

	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			key := fmt.Sprintf("objects/%d", i)

			record := ObjectRecord{
				Info: storage.ObjectInfo{
					Key:      key,
					Size:     1024,
					Checksum: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				},
				NodeID: "node-1",
			}

			if err := server.Store(key, record); err != nil {
				t.Errorf("store: %v", err)
				return
			}

			if _, err := server.Get(key); err != nil {
				t.Errorf("get: %v", err)
			}

			if err := server.Delete(key); err != nil {
				t.Errorf("delete: %v", err)
			}
		}(i)
	}

	wg.Wait()
}

func TestObjectCatalogStoreIfAbsent(t *testing.T) {
	server := &Server{
		objects: make(map[string]objectRecord),
	}

	key := "documents/report.pdf"

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		},
		NodeID: "node-1",
	}

	if err := server.StoreIfAbsent(key, record); err != nil {
		t.Fatalf("store object: %v", err)
	}

	got, err := server.Get(key)
	if err != nil {
		t.Fatalf("get object: %v", err)
	}

	if got.NodeID != record.NodeID {
		t.Fatalf("unexpected node ID: got %q, want %q", got.NodeID, record.NodeID)
	}
	if got.Status != ObjectStatusActive {
		t.Fatalf(
			"Status = %q, want %q",
			got.Status,
			ObjectStatusActive,
		)
	}
	err = server.StoreIfAbsent(key, record)
	if !errors.Is(err, internalErrors.ErrObjectRecordAlreadyExists) {
		t.Fatalf(
			"expected ErrObjectRecordAlreadyExists, got %v",
			err,
		)
	}

	got, err = server.Get(key)
	if err != nil {
		t.Fatalf("original record should remain: %v", err)
	}

	if got.NodeID != "node-1" {
		t.Fatalf("original record was unexpectedly replaced")
	}
}

func TestObjectCatalogStoreIfAbsentConcurrent(t *testing.T) {
	server := &Server{
		objects: make(map[string]objectRecord),
	}

	const workers = 20
	key := "documents/shared.pdf"

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		},
		NodeID: "node-1",
	}

	var wg sync.WaitGroup
	var successCount int
	var alreadyExistsCount int
	var mu sync.Mutex

	for i := 0; i < workers; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			err := server.StoreIfAbsent(key, record)

			mu.Lock()
			defer mu.Unlock()

			switch {
			case err == nil:
				successCount++
			case errors.Is(err, internalErrors.ErrObjectRecordAlreadyExists):
				alreadyExistsCount++
			default:
				t.Errorf("unexpected StoreIfAbsent error: %v", err)
			}
		}()
	}

	wg.Wait()

	if successCount != 1 {
		t.Fatalf("expected 1 successful store, got %d", successCount)
	}

	if alreadyExistsCount != workers-1 {
		t.Fatalf(
			"expected %d already-exists errors, got %d",
			workers-1,
			alreadyExistsCount,
		)
	}
}

func TestObjectCatalogStoreIfAbsentPersistenceFailure(t *testing.T) {
	dir := t.TempDir()

	key := "documents/report.pdf"

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		},
		NodeID: "node-1",
	}

	server := &Server{
		objects:         make(map[string]objectRecord),
		objectIndexPath: dir,
	}

	err := server.StoreIfAbsent(key, record)
	if err == nil {
		t.Fatal("expected persistence error")
	}

	if _, exists := server.objects[key]; exists {
		t.Fatal("object record must not be stored in memory after persistence failure")
	}
}

func TestObjectCatalogStoreDefaultsStatusToActive(t *testing.T) {
	server := &Server{
		objects: make(map[string]objectRecord),
	}

	key := "documents/report.pdf"
	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: "node-1",
	}

	if err := server.Store(key, record); err != nil {
		t.Fatalf("Store() error = %v", err)
	}

	got, err := server.Get(key)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}

	if got.Status != ObjectStatusActive {
		t.Fatalf("Status = %q, want %q", got.Status, ObjectStatusActive)
	}
}

func TestObjectCatalogStoreRejectsUnknownStatus(t *testing.T) {
	server := &Server{
		objects: make(map[string]objectRecord),
	}

	key := "documents/report.pdf"
	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: "node-1",
		Status: ObjectStatus("unknown"),
	}

	err := server.Store(key, record)

	if !errors.Is(err, internalErrors.ErrObjectRecordInvalid) {
		t.Fatalf(
			"error = %v, want ErrObjectRecordInvalid",
			err,
		)
	}

	if len(server.objects) != 0 {
		t.Fatal("unknown status record must not be stored")
	}
}

func TestObjectCatalogStoreRejectsDeletingRecordOverwrite(t *testing.T) {
	server := &Server{
		objects: make(map[string]objectRecord),
	}

	key := "documents/report.pdf"
	original := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: "node-1",
		Status: ObjectStatusDeleting,
	}

	if err := server.Store(key, original); err != nil {
		t.Fatalf("Store() original error = %v", err)
	}

	replacement := original
	replacement.NodeID = "node-2"
	replacement.Status = ObjectStatusActive

	err := server.Store(key, replacement)

	if !errors.Is(err, internalErrors.ErrObjectRecordConflict) {
		t.Fatalf(
			"error = %v, want ErrObjectRecordConflict",
			err,
		)
	}

	got, err := server.Get(key)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}

	if got.NodeID != "node-1" {
		t.Fatalf("NodeID = %q, want node-1", got.NodeID)
	}

	if got.Status != ObjectStatusDeleting {
		t.Fatalf(
			"Status = %q, want %q",
			got.Status,
			ObjectStatusDeleting,
		)
	}
}

func TestObjectCatalogStoreIfAbsentRejectsUnknownStatus(t *testing.T) {
	server := &Server{
		objects: make(map[string]objectRecord),
	}

	key := "documents/report.pdf"

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: "node-1",
		Status: ObjectStatus("unknown"),
	}

	err := server.StoreIfAbsent(key, record)

	if !errors.Is(err, internalErrors.ErrObjectRecordInvalid) {
		t.Fatalf(
			"error = %v, want ErrObjectRecordInvalid",
			err,
		)
	}

	if len(server.objects) != 0 {
		t.Fatal("unknown status record must not be stored")
	}
}

func TestObjectCatalogMarkDeleting(t *testing.T) {
	server := &Server{
		objects: make(map[string]objectRecord),
	}

	key := "documents/report.pdf"
	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: "node-1",
	}

	if err := server.Store(key, record); err != nil {
		t.Fatalf("Store() error = %v", err)
	}

	if err := server.MarkDeleting(key, record); err != nil {
		t.Fatalf("MarkDeleting() error = %v", err)
	}

	got, err := server.Get(key)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}

	if got.Status != ObjectStatusDeleting {
		t.Fatalf("Status = %q, want %q", got.Status, ObjectStatusDeleting)
	}
}

func TestObjectCatalogMarkDeletingIsIdempotent(t *testing.T) {
	server := &Server{
		objects: make(map[string]objectRecord),
	}

	key := "documents/report.pdf"
	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: "node-1",
	}

	if err := server.Store(key, record); err != nil {
		t.Fatalf("Store() error = %v", err)
	}

	if err := server.MarkDeleting(key, record); err != nil {
		t.Fatalf("first MarkDeleting() error = %v", err)
	}

	if err := server.MarkDeleting(key, record); err != nil {
		t.Fatalf("second MarkDeleting() error = %v", err)
	}
}

func TestObjectCatalogMarkDeletingRejectsIdentityMismatch(t *testing.T) {
	server := &Server{
		objects: make(map[string]objectRecord),
	}

	key := "documents/report.pdf"
	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: "node-1",
	}

	if err := server.Store(key, record); err != nil {
		t.Fatalf("Store() error = %v", err)
	}

	expected := record
	expected.NodeID = "node-2"

	err := server.MarkDeleting(key, expected)
	if !errors.Is(err, internalErrors.ErrObjectRecordConflict) {
		t.Fatalf("error = %v, want ErrObjectRecordConflict", err)
	}

	got, err := server.Get(key)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}

	if got.Status != ObjectStatusActive {
		t.Fatalf("Status = %q, want %q", got.Status, ObjectStatusActive)
	}
}

func TestObjectCatalogMarkDeletingNotFound(t *testing.T) {
	server := &Server{
		objects: make(map[string]objectRecord),
	}

	key := "documents/report.pdf"
	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: "node-1",
	}

	err := server.MarkDeleting(key, record)
	if !errors.Is(err, internalErrors.ErrObjectRecordNotFound) {
		t.Fatalf("error = %v, want ErrObjectRecordNotFound", err)
	}
}

func TestObjectCatalogMarkDeletingPersistenceFailure(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "object-index")
	key := "documents/report.pdf"
	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: "node-1",
	}

	server := &Server{
		objects:         make(map[string]objectRecord),
		objectIndexPath: dir,
	}

	if err := server.Store(key, record); err != nil {
		t.Fatalf("Store() error = %v", err)
	}
	if err := os.Remove(filepath.Join(dir)); err != nil {
		t.Fatalf("Remove() index file error = %v", err)
	}

	if err := os.Mkdir(dir, 0755); err != nil {
		t.Fatalf("Mkdir() error = %v", err)
	}
	err := server.MarkDeleting(key, record)
	if err == nil {
		t.Fatal("expected persistence error")
	}

	got, getErr := server.Get(key)
	if getErr != nil {
		t.Fatalf("Get() error = %v", getErr)
	}

	if got.Status != ObjectStatusActive {
		t.Fatalf(
			"Status = %q, want %q after persistence failure",
			got.Status,
			ObjectStatusActive,
		)
	}
}

func TestObjectCatalogDeleteIfMatch(t *testing.T) {
	server := &Server{
		objects: make(map[string]objectRecord),
	}

	key := "documents/report.pdf"
	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: "node-1",
	}

	if err := server.Store(key, record); err != nil {
		t.Fatalf("Store() error = %v", err)
	}

	if err := server.MarkDeleting(key, record); err != nil {
		t.Fatalf("MarkDeleting() error = %v", err)
	}

	expected := record
	expected.Status = ObjectStatusDeleting

	if err := server.DeleteIfMatch(key, expected); err != nil {
		t.Fatalf("DeleteIfMatch() error = %v", err)
	}

	if _, err := server.Get(key); !errors.Is(err, internalErrors.ErrObjectRecordNotFound) {
		t.Fatalf("Get() error = %v, want ErrObjectRecordNotFound", err)
	}
}

func TestObjectCatalogDeleteIfMatchRejectsActiveRecord(t *testing.T) {
	server := &Server{
		objects: make(map[string]objectRecord),
	}

	key := "documents/report.pdf"
	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: "node-1",
	}

	if err := server.Store(key, record); err != nil {
		t.Fatalf("Store() error = %v", err)
	}

	err := server.DeleteIfMatch(key, record)
	if !errors.Is(err, internalErrors.ErrObjectRecordConflict) {
		t.Fatalf("error = %v, want ErrObjectRecordConflict", err)
	}

	if _, err := server.Get(key); err != nil {
		t.Fatalf("active record must remain: %v", err)
	}
}

func TestObjectCatalogDeleteIfMatchRejectsIdentityMismatch(t *testing.T) {
	server := &Server{
		objects: make(map[string]objectRecord),
	}

	key := "documents/report.pdf"
	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: "node-1",
	}

	if err := server.Store(key, record); err != nil {
		t.Fatalf("Store() error = %v", err)
	}

	if err := server.MarkDeleting(key, record); err != nil {
		t.Fatalf("MarkDeleting() error = %v", err)
	}

	expected := record
	expected.Status = ObjectStatusDeleting
	expected.NodeID = "node-2"

	err := server.DeleteIfMatch(key, expected)
	if !errors.Is(err, internalErrors.ErrObjectRecordConflict) {
		t.Fatalf("error = %v, want ErrObjectRecordConflict", err)
	}

	got, err := server.Get(key)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}

	if got.Status != ObjectStatusDeleting || got.NodeID != "node-1" {
		t.Fatal("original deleting record must remain unchanged")
	}
}

func TestObjectCatalogDeleteIfMatchNotFound(t *testing.T) {
	server := &Server{
		objects: make(map[string]objectRecord),
	}

	key := "documents/report.pdf"
	expected := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: "node-1",
		Status: ObjectStatusDeleting,
	}

	err := server.DeleteIfMatch(key, expected)
	if !errors.Is(err, internalErrors.ErrObjectRecordNotFound) {
		t.Fatalf("error = %v, want ErrObjectRecordNotFound", err)
	}
}

func TestObjectCatalogDeleteIfMatchPersistenceFailure(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "object-index")
	key := "documents/report.pdf"

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      key,
			Size:     1024,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: "node-1",
	}

	server := &Server{
		objects:         make(map[string]objectRecord),
		objectIndexPath: dir,
	}

	if err := server.Store(key, record); err != nil {
		t.Fatalf("Store() error = %v", err)
	}

	if err := server.MarkDeleting(key, record); err != nil {
		t.Fatalf("MarkDeleting() error = %v", err)
	}

	// Replace the index file with a directory to force persistence failure.
	if err := os.Remove(dir); err != nil {
		t.Fatalf("Remove() index file error = %v", err)
	}

	if err := os.Mkdir(dir, 0755); err != nil {
		t.Fatalf("Mkdir() error = %v", err)
	}

	expected := record
	expected.Status = ObjectStatusDeleting

	err := server.DeleteIfMatch(key, expected)
	if err == nil {
		t.Fatal("expected persistence error")
	}

	got, getErr := server.Get(key)
	if getErr != nil {
		t.Fatalf("Get() error = %v", getErr)
	}

	if got.Status != ObjectStatusDeleting {
		t.Fatalf(
			"Status = %q, want %q after persistence failure",
			got.Status,
			ObjectStatusDeleting,
		)
	}
}
func TestObjectCatalogListDeletingEmpty(t *testing.T) {
	server := &Server{
		objects: make(map[string]objectRecord),
	}

	got, err := server.ListDeleting()
	if err != nil {
		t.Fatalf("ListDeleting() error = %v", err)
	}

	if got == nil {
		t.Fatal("ListDeleting() returned nil, want empty slice")
	}

	if len(got) != 0 {
		t.Fatalf("ListDeleting() returned %d records, want 0", len(got))
	}
}
func TestObjectCatalogListDeleting(t *testing.T) {
	server := &Server{
		objects: make(map[string]objectRecord),
	}

	records := []ObjectRecord{
		{
			Info: storage.ObjectInfo{
				Key:      "documents/z.pdf",
				Size:     1024,
				Checksum: strings.Repeat("a", 64),
			},
			NodeID: "node-1",
		},
		{
			Info: storage.ObjectInfo{
				Key:      "documents/b.pdf",
				Size:     1024,
				Checksum: strings.Repeat("b", 64),
			},
			NodeID: "node-2",
		},
		{
			Info: storage.ObjectInfo{
				Key:      "documents/a.pdf",
				Size:     1024,
				Checksum: strings.Repeat("c", 64),
			},
			NodeID: "node-3",
		},
	}

	for _, record := range records {
		if err := server.Store(record.Info.Key, record); err != nil {
			t.Fatalf("Store(%q) error = %v", record.Info.Key, err)
		}
	}

	for _, key := range []string{
		"documents/a.pdf",
		"documents/b.pdf",
	} {
		record, err := server.Get(key)
		if err != nil {
			t.Fatalf("Get(%q) error = %v", key, err)
		}

		if err := server.MarkDeleting(key, record); err != nil {
			t.Fatalf("MarkDeleting(%q) error = %v", key, err)
		}
	}

	got, err := server.ListDeleting()
	if err != nil {
		t.Fatalf("ListDeleting() error = %v", err)
	}

	if len(got) != 2 {
		t.Fatalf("ListDeleting() returned %d records, want 2", len(got))
	}

	if got[0].Info.Key != "documents/a.pdf" {
		t.Errorf("got[0].Info.Key = %q, want documents/a.pdf", got[0].Info.Key)
	}

	if got[1].Info.Key != "documents/b.pdf" {
		t.Errorf("got[1].Info.Key = %q, want documents/b.pdf", got[1].Info.Key)
	}

	for _, record := range got {
		if record.Status != ObjectStatusDeleting {
			t.Errorf("record %q has status %q, want deleting",
				record.Info.Key, record.Status)
		}
	}
}
func TestObjectCatalogListDeletingDoesNotMutateRecords(t *testing.T) {
	server := &Server{
		objects: make(map[string]objectRecord),
	}

	record := ObjectRecord{
		Info: storage.ObjectInfo{
			Key:      "documents/report.pdf",
			Size:     1024,
			Checksum: strings.Repeat("a", 64),
		},
		NodeID: "node-1",
	}

	if err := server.Store(record.Info.Key, record); err != nil {
		t.Fatalf("Store() error = %v", err)
	}

	if err := server.MarkDeleting(record.Info.Key, record); err != nil {
		t.Fatalf("MarkDeleting() error = %v", err)
	}

	before, err := server.Get(record.Info.Key)
	if err != nil {
		t.Fatalf("Get() before error = %v", err)
	}

	if _, err := server.ListDeleting(); err != nil {
		t.Fatalf("ListDeleting() error = %v", err)
	}

	after, err := server.Get(record.Info.Key)
	if err != nil {
		t.Fatalf("Get() after error = %v", err)
	}

	if before != after {
		t.Fatalf(
			"record changed after ListDeleting(): before=%+v after=%+v",
			before,
			after,
		)
	}
}
