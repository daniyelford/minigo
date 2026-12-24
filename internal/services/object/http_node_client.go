package object

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"minigo/internal/coordinator"
	"minigo/pkg/storage"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

type HTTPStorageNodeClient struct {
	client *http.Client
}

var _ StorageNodeClient = (*HTTPStorageNodeClient)(nil)

func NewHTTPStorageNodeClient(client *http.Client) *HTTPStorageNodeClient {
	if client == nil {
		client = &http.Client{
			Timeout: 0,
		}
	}

	return &HTTPStorageNodeClient{
		client: client,
	}
}
func buildNodeObjectURL(node coordinator.Node, key string) (string, error) {
	if err := storage.ValidateKey(key); err != nil {
		return "", err
	}

	address := strings.TrimSpace(node.Address)
	parsed, err := url.Parse(address)
	if err != nil {
		return "", fmt.Errorf("invalid storage node address: %w", err)
	}

	if (parsed.Scheme != "http" && parsed.Scheme != "https") ||
		parsed.Host == "" ||
		parsed.User != nil ||
		parsed.RawQuery != "" ||
		parsed.Fragment != "" ||
		parsed.Opaque != "" {
		return "", errors.New("invalid storage node address")
	}

	basePath := strings.TrimRight(parsed.Path, "/")
	baseRawPath := strings.TrimRight(parsed.EscapedPath(), "/")

	parsed.Path = basePath + "/objects/" + key
	parsed.RawPath = baseRawPath + "/objects/" + url.PathEscape(key)

	return parsed.String(), nil
}
func validateNodeObjectInfo(info storage.ObjectInfo, expectedKey string) error {
	if err := storage.ValidateKey(info.Key); err != nil {
		return err
	}

	if info.Key != expectedKey ||
		info.Size < 0 ||
		len(info.Checksum) != sha256.Size*2 ||
		info.LastModified.IsZero() {
		return errors.New("invalid storage node object metadata")
	}

	if _, err := hex.DecodeString(info.Checksum); err != nil {
		return errors.New("invalid storage node object checksum")
	}

	return nil
}
func (c *HTTPStorageNodeClient) Put(
	ctx context.Context,
	node coordinator.Node,
	key string,
	metadata storage.ObjectMetadata,
	source io.Reader,
) (storage.ObjectInfo, error) {
	var result storage.ObjectInfo

	if ctx == nil || source == nil {
		return result, storage.ErrInvalidEngine
	}

	if c == nil || c.client == nil {
		return result, storage.ErrInvalidEngine
	}

	requestURL, err := buildNodeObjectURL(node, key)
	if err != nil {
		return result, err
	}

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPut,
		requestURL,
		source,
	)
	if err != nil {
		return result, fmt.Errorf("create node upload request: %w", err)
	}

	req.Header.Set("X-Object-Filename", metadata.Filename)
	req.Header.Set("X-Upload-ID", metadata.UploadID)
	if metadata.ContentType != "" {
		req.Header.Set("Content-Type", metadata.ContentType)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return result, fmt.Errorf("upload object to storage node: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		return result, &NodeHTTPError{
			Operation:  "upload",
			StatusCode: resp.StatusCode,
		}
	}

	if err := json.NewDecoder(
		io.LimitReader(resp.Body, 1<<20),
	).Decode(&result); err != nil {
		return storage.ObjectInfo{}, fmt.Errorf(
			"decode storage node upload response: %w",
			err,
		)
	}

	if err := validateNodeObjectInfo(result, key); err != nil {
		return storage.ObjectInfo{}, err
	}

	return result, nil
}
func (c *HTTPStorageNodeClient) Get(
	ctx context.Context,
	node coordinator.Node,
	key string,
) (io.ReadCloser, storage.ObjectInfo, error) {
	var result storage.ObjectInfo

	if ctx == nil || c == nil || c.client == nil {
		return nil, result, storage.ErrInvalidEngine
	}

	requestURL, err := buildNodeObjectURL(node, key)
	if err != nil {
		return nil, result, err
	}

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodGet,
		requestURL,
		nil,
	)
	if err != nil {
		return nil, result, fmt.Errorf("create node download request: %w", err)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return nil, result, fmt.Errorf("download object from storage node: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		return nil, result, &NodeHTTPError{
			Operation:  "download",
			StatusCode: resp.StatusCode,
		}
	}

	checksum := resp.Header.Get("X-Checksum-SHA256")
	lastModified, err := http.ParseTime(resp.Header.Get("Last-Modified"))
	if err != nil {
		resp.Body.Close()
		return nil, result, fmt.Errorf("invalid storage node Last-Modified header: %w", err)
	}
	disposition := resp.Header.Get("Content-Disposition")
	_, params, err := mime.ParseMediaType(disposition)
	if err != nil {
		resp.Body.Close()
		return nil, result, fmt.Errorf("invalid storage node Content-Disposition header: %w", err)
	}
	filename := params["filename"]
	if filename == "" {
		resp.Body.Close()
		return nil, result, errors.New("storage node response has no filename")
	}
	result = storage.ObjectInfo{
		Key:          key,
		Filename:     filename,
		ContentType:  resp.Header.Get("Content-Type"),
		Size:         resp.ContentLength,
		Checksum:     checksum,
		LastModified: lastModified,
	}

	if err := validateNodeObjectInfo(result, key); err != nil {
		resp.Body.Close()
		return nil, storage.ObjectInfo{}, err
	}

	return resp.Body, result, nil
}

// GetRange downloads an object, optionally requesting a byte range.
func (c *HTTPStorageNodeClient) GetRange(
	ctx context.Context,
	node coordinator.Node,
	key string,
	rangeHeader string,
	ifRange string,
) (NodeDownloadResponse, error) {
	var result NodeDownloadResponse

	if ctx == nil || c == nil || c.client == nil {
		return result, storage.ErrInvalidEngine
	}

	requestURL, err := buildNodeObjectURL(node, key)
	if err != nil {
		return result, err
	}

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodGet,
		requestURL,
		nil,
	)
	if err != nil {
		return result, fmt.Errorf("create node range download request: %w", err)
	}

	if rangeHeader != "" {
		req.Header.Set("Range", rangeHeader)
	}
	if ifRange != "" {
		req.Header.Set("If-Range", ifRange)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return result, fmt.Errorf("download range from storage node: %w", err)
	}

	if resp.StatusCode != http.StatusOK &&
		resp.StatusCode != http.StatusPartialContent &&
		resp.StatusCode != http.StatusRequestedRangeNotSatisfiable {
		defer resp.Body.Close()

		return result, &NodeHTTPError{
			Operation:  "range download",
			StatusCode: resp.StatusCode,
		}
	}

	fail := func(err error) (NodeDownloadResponse, error) {
		_ = resp.Body.Close()
		return NodeDownloadResponse{}, err
	}

	lastModified, err := http.ParseTime(resp.Header.Get("Last-Modified"))
	if err != nil {
		return fail(fmt.Errorf(
			"invalid storage node Last-Modified header: %w",
			err,
		))
	}

	disposition := resp.Header.Get("Content-Disposition")
	_, params, err := mime.ParseMediaType(disposition)
	if err != nil {
		return fail(fmt.Errorf(
			"invalid storage node Content-Disposition header: %w",
			err,
		))
	}

	filename := params["filename"]
	if filename == "" {
		return fail(errors.New(
			"storage node response has no filename",
		))
	}

	size := resp.ContentLength

	switch resp.StatusCode {
	case http.StatusPartialContent,
		http.StatusRequestedRangeNotSatisfiable:

		contentRange := resp.Header.Get("Content-Range")
		slash := strings.LastIndex(contentRange, "/")
		if slash < 0 || slash == len(contentRange)-1 {
			return fail(errors.New(
				"invalid storage node Content-Range header",
			))
		}

		size, err = strconv.ParseInt(contentRange[slash+1:], 10, 64)
		if err != nil || size < 0 {
			return fail(errors.New(
				"invalid storage node Content-Range total size",
			))
		}
	}

	info := storage.ObjectInfo{
		Key:          key,
		Filename:     filename,
		ContentType:  resp.Header.Get("Content-Type"),
		Size:         size,
		Checksum:     resp.Header.Get("X-Checksum-SHA256"),
		LastModified: lastModified,
	}

	if err := validateNodeObjectInfo(info, key); err != nil {
		return fail(err)
	}

	result = NodeDownloadResponse{
		Body:       resp.Body,
		Info:       info,
		StatusCode: resp.StatusCode,
		Header:     resp.Header.Clone(),
	}

	return result, nil
}

func (c *HTTPStorageNodeClient) Stat(
	ctx context.Context,
	node coordinator.Node,
	key string,
) (storage.ObjectInfo, error) {
	var result storage.ObjectInfo

	if ctx == nil || c == nil || c.client == nil {
		return result, storage.ErrInvalidEngine
	}

	requestURL, err := buildNodeObjectURL(node, key)
	if err != nil {
		return result, err
	}

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodHead,
		requestURL,
		nil,
	)
	if err != nil {
		return result, fmt.Errorf("create node stat request: %w", err)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return result, fmt.Errorf("stat object on storage node: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return result, &NodeHTTPError{
			Operation:  "stat",
			StatusCode: resp.StatusCode,
		}
	}

	lastModified, err := http.ParseTime(resp.Header.Get("Last-Modified"))
	if err != nil {
		return result, fmt.Errorf("invalid storage node Last-Modified header: %w", err)
	}

	disposition := resp.Header.Get("Content-Disposition")
	_, params, err := mime.ParseMediaType(disposition)
	if err != nil {
		return result, fmt.Errorf("invalid storage node Content-Disposition header: %w", err)
	}

	filename := params["filename"]
	if filename == "" {
		return result, errors.New("storage node response has no filename")
	}

	result = storage.ObjectInfo{
		Key:          key,
		Filename:     filename,
		ContentType:  resp.Header.Get("Content-Type"),
		Size:         resp.ContentLength,
		Checksum:     resp.Header.Get("X-Checksum-SHA256"),
		LastModified: lastModified,
	}

	if err := validateNodeObjectInfo(result, key); err != nil {
		return storage.ObjectInfo{}, err
	}

	return result, nil
}
func (c *HTTPStorageNodeClient) Delete(
	ctx context.Context,
	node coordinator.Node,
	key string,
) error {
	return c.delete(ctx, node, key, "", false)
}

func (c *HTTPStorageNodeClient) DeleteIfUploadID(
	ctx context.Context,
	node coordinator.Node,
	key string,
	uploadID string,
) error {
	if uploadID == "" {
		return storage.ErrInvalidUploadID
	}

	return c.delete(ctx, node, key, uploadID, true)
}

func (c *HTTPStorageNodeClient) delete(
	ctx context.Context,
	node coordinator.Node,
	key string,
	uploadID string,
	conditional bool,
) error {
	if ctx == nil || c == nil || c.client == nil {
		return storage.ErrInvalidEngine
	}

	requestURL, err := buildNodeObjectURL(node, key)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodDelete,
		requestURL,
		nil,
	)
	if err != nil {
		return fmt.Errorf("create node delete request: %w", err)
	}

	if conditional {
		req.Header.Set("X-Upload-ID", uploadID)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("delete object from storage node: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent {
		return &NodeHTTPError{
			Operation:  "delete",
			StatusCode: resp.StatusCode,
		}
	}

	return nil
}
