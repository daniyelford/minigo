package object

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"

	"minigo/internal/internalErrors"
	"minigo/pkg/storage"
)

type ObjectService struct {
	placement  PlacementManager
	nodes      NodeProvider
	catalog    ObjectCatalog
	nodeClient StorageNodeClient
}

var _ Service = (*ObjectService)(nil)

func NewObjectService(
	placement PlacementManager,
	nodes NodeProvider,
	catalog ObjectCatalog,
	nodeClient StorageNodeClient,
) (*ObjectService, error) {
	if placement == nil ||
		nodes == nil ||
		catalog == nil ||
		nodeClient == nil {
		return nil, ErrInvalidObjectService
	}

	return &ObjectService{
		placement:  placement,
		nodes:      nodes,
		catalog:    catalog,
		nodeClient: nodeClient,
	}, nil
}

func (s *ObjectService) Download(
	ctx context.Context,
	key string,
) (io.ReadCloser, storage.ObjectInfo, error) {
	if ctx == nil {
		return nil, storage.ObjectInfo{}, ErrInvalidUpload
	}

	if err := ctx.Err(); err != nil {
		return nil, storage.ObjectInfo{}, err
	}

	if err := storage.ValidateKey(key); err != nil {
		return nil, storage.ObjectInfo{}, err
	}

	record, err := s.catalog.Get(ctx, key)
	if err != nil {
		if errors.Is(err, internalErrors.ErrObjectRecordNotFound) {
			return nil, storage.ObjectInfo{}, storage.ErrObjectNotFound
		}

		return nil, storage.ObjectInfo{}, err
	}

	if record.NodeID == "" || record.Info.Key != key {
		return nil, storage.ObjectInfo{}, ErrInvalidPlacement
	}
	if record.Status == "deleting" {
		return nil, storage.ObjectInfo{}, storage.ErrObjectNotFound
	}
	node, err := s.nodes.GetNode(ctx, record.NodeID)
	if err != nil {
		return nil, storage.ObjectInfo{}, errors.Join(ErrStorageNodeOffline, err)
	}

	if node.ID != record.NodeID || node.Address == "" || node.Status != "online" {
		return nil, storage.ObjectInfo{}, ErrStorageNodeOffline
	}

	reader, info, err := s.nodeClient.Get(ctx, node, key)
	if err != nil {
		return nil, storage.ObjectInfo{}, classifyNodeError(err)
	}

	if reader == nil || info.Key != key {
		if reader != nil {
			_ = reader.Close()
		}

		return nil, storage.ObjectInfo{}, ErrInvalidPlacement
	}
	if !objectMetadataMatches(record.Info, info) {
		_ = reader.Close()
		return nil, storage.ObjectInfo{}, ErrObjectMetadataMismatch
	}

	return reader, info, nil
}

func (s *ObjectService) DownloadRange(
	ctx context.Context,
	key string,
	rangeHeader string,
	ifRange string,
) (RangeDownloadResponse, error) {
	var result RangeDownloadResponse

	if ctx == nil {
		return result, ErrInvalidUpload
	}

	if err := ctx.Err(); err != nil {
		return result, err
	}

	if err := storage.ValidateKey(key); err != nil {
		return result, err
	}

	rangeClient, ok := s.nodeClient.(RangeStorageNodeClient)
	if !ok {
		return result, errors.New("storage node client does not support range downloads")
	}

	record, err := s.catalog.Get(ctx, key)
	if err != nil {
		if errors.Is(err, internalErrors.ErrObjectRecordNotFound) {
			return result, storage.ErrObjectNotFound
		}
		return result, err
	}

	if record.NodeID == "" || record.Info.Key != key {
		return result, ErrInvalidPlacement
	}

	if record.Status == "deleting" {
		return result, storage.ErrObjectNotFound
	}

	node, err := s.nodes.GetNode(ctx, record.NodeID)
	if err != nil {
		return result, errors.Join(ErrStorageNodeOffline, err)
	}

	if node.ID != record.NodeID ||
		node.Address == "" ||
		node.Status != "online" {
		return result, ErrStorageNodeOffline
	}

	nodeResponse, err := rangeClient.GetRange(
		ctx,
		node,
		key,
		rangeHeader,
		ifRange,
	)
	if err != nil {
		return result, classifyNodeError(err)
	}

	if nodeResponse.Body == nil {
		return result, ErrInvalidPlacement
	}

	if nodeResponse.StatusCode != http.StatusOK &&
		nodeResponse.StatusCode != http.StatusPartialContent &&
		nodeResponse.StatusCode != http.StatusRequestedRangeNotSatisfiable {
		_ = nodeResponse.Body.Close()
		return result, ErrInvalidPlacement
	}

	if !objectMetadataMatches(record.Info, nodeResponse.Info) {
		_ = nodeResponse.Body.Close()
		return result, ErrObjectMetadataMismatch
	}

	return RangeDownloadResponse{
		Body:       nodeResponse.Body,
		Info:       nodeResponse.Info,
		StatusCode: nodeResponse.StatusCode,
		Header:     nodeResponse.Header,
	}, nil
}

var _ RangeDownloadService = (*ObjectService)(nil)

func (s *ObjectService) Delete(
	ctx context.Context,
	key string,
) error {
	if ctx == nil {
		return ErrInvalidUpload
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if err := storage.ValidateKey(key); err != nil {
		return err
	}

	record, err := s.catalog.Get(ctx, key)
	if err != nil {
		if errors.Is(err, internalErrors.ErrObjectRecordNotFound) {
			return storage.ErrObjectNotFound
		}

		return err
	}

	if record.NodeID == "" || record.Info.Key != key {
		return ErrInvalidPlacement
	}

	// Resolve and validate the node before marking the record.
	node, err := s.nodes.GetNode(ctx, record.NodeID)
	if err != nil {
		return errors.Join(ErrStorageNodeOffline, err)
	}

	if node.ID != record.NodeID ||
		node.Address == "" ||
		node.Status != "online" {
		return ErrStorageNodeOffline
	}

	// Persist the deletion intent before touching node storage.
	if err := s.catalog.MarkDeleting(ctx, key, record); err != nil {
		return err
	}

	// A missing object on the node is already a successful deletion.
	if err := s.nodeClient.Delete(ctx, node, key); err != nil {
		var nodeErr *NodeHTTPError

		if !errors.As(err, &nodeErr) ||
			nodeErr.StatusCode != http.StatusNotFound {
			return classifyNodeError(err)
		}
	}

	// Commit only if the catalog record still matches this deletion.
	expected := record
	expected.Status = "deleting"

	return s.catalog.DeleteIfMatch(ctx, key, expected)
}
func (s *ObjectService) Stat(
	ctx context.Context,
	key string,
) (storage.ObjectInfo, error) {
	if ctx == nil {
		return storage.ObjectInfo{}, ErrInvalidUpload
	}

	if err := ctx.Err(); err != nil {
		return storage.ObjectInfo{}, err
	}

	if err := storage.ValidateKey(key); err != nil {
		return storage.ObjectInfo{}, err
	}

	record, err := s.catalog.Get(ctx, key)
	if err != nil {
		if errors.Is(err, internalErrors.ErrObjectRecordNotFound) {
			return storage.ObjectInfo{}, storage.ErrObjectNotFound
		}

		return storage.ObjectInfo{}, err
	}

	if record.NodeID == "" || record.Info.Key != key {
		return storage.ObjectInfo{}, ErrInvalidPlacement
	}
	if record.Status == "deleting" {
		return storage.ObjectInfo{}, storage.ErrObjectNotFound
	}
	node, err := s.nodes.GetNode(ctx, record.NodeID)
	if err != nil {
		return storage.ObjectInfo{}, errors.Join(ErrStorageNodeOffline, err)
	}

	if node.ID != record.NodeID || node.Address == "" || node.Status != "online" {
		return storage.ObjectInfo{}, ErrStorageNodeOffline
	}

	info, err := s.nodeClient.Stat(ctx, node, key)
	if err != nil {
		return storage.ObjectInfo{}, classifyNodeError(err)
	}

	if info.Key != key {
		return storage.ObjectInfo{}, ErrInvalidPlacement
	}

	if !objectMetadataMatches(record.Info, info) {
		return storage.ObjectInfo{}, ErrObjectMetadataMismatch
	}

	return info, nil
}
func (s *ObjectService) RecoverDeletions(
	ctx context.Context,
) error {
	if ctx == nil {
		return ErrInvalidUpload
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	records, err := s.catalog.ListDeleting(ctx)
	if err != nil {
		return err
	}

	var recoveryErrors []error

	for _, record := range records {
		if err := ctx.Err(); err != nil {
			return errors.Join(
				append(recoveryErrors, err)...,
			)
		}

		key := record.Info.Key

		if err := storage.ValidateKey(key); err != nil {
			recoveryErrors = append(
				recoveryErrors,
				errors.Join(ErrInvalidPlacement, err),
			)
			continue
		}

		if record.NodeID == "" {
			recoveryErrors = append(
				recoveryErrors,
				ErrInvalidPlacement,
			)
			continue
		}

		if record.Status != "deleting" {
			recoveryErrors = append(
				recoveryErrors,
				ErrInvalidPlacement,
			)
			continue
		}

		node, err := s.nodes.GetNode(ctx, record.NodeID)
		if err != nil {
			if ctx.Err() != nil {
				return errors.Join(
					append(recoveryErrors, ctx.Err())...,
				)
			}

			recoveryErrors = append(
				recoveryErrors,
				errors.Join(ErrStorageNodeOffline, err),
			)
			continue
		}

		if node.ID != record.NodeID ||
			node.Address == "" ||
			node.Status != "online" {
			recoveryErrors = append(
				recoveryErrors,
				ErrStorageNodeOffline,
			)
			continue
		}

		if err := ctx.Err(); err != nil {
			return errors.Join(
				append(recoveryErrors, err)...,
			)
		}

		err = s.nodeClient.Delete(ctx, node, key)
		if err != nil {
			var nodeErr *NodeHTTPError

			if !errors.As(err, &nodeErr) ||
				nodeErr.StatusCode != http.StatusNotFound {
				if ctx.Err() != nil {
					return errors.Join(
						append(recoveryErrors, ctx.Err())...,
					)
				}

				recoveryErrors = append(
					recoveryErrors,
					classifyNodeError(err),
				)
				continue
			}
		}

		if err := ctx.Err(); err != nil {
			return errors.Join(
				append(recoveryErrors, err)...,
			)
		}

		if err := s.catalog.DeleteIfMatch(
			ctx,
			key,
			record,
		); err != nil {
			if ctx.Err() != nil {
				return errors.Join(
					append(recoveryErrors, ctx.Err())...,
				)
			}

			recoveryErrors = append(
				recoveryErrors,
				err,
			)
		}
	}

	return errors.Join(recoveryErrors...)
}
func objectMetadataMatches(
	catalogInfo storage.ObjectInfo,
	nodeInfo storage.ObjectInfo,
) bool {
	return catalogInfo.Size == nodeInfo.Size &&
		strings.EqualFold(catalogInfo.Checksum, nodeInfo.Checksum)
}
