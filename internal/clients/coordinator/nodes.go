package coordinator

import (
	"context"
	"errors"
	"net/http"

	corecoordinator "minigo/internal/coordinator"
)

var _ interface {
	GetNode(ctx context.Context, id string) (corecoordinator.Node, error)
} = (*Client)(nil)

// GetNode retrieves a storage node by its ID.
func (c *Client) GetNode(
	ctx context.Context,
	id string,
) (corecoordinator.Node, error) {
	var node corecoordinator.Node

	err := c.do(
		ctx,
		http.MethodGet,
		"nodes/"+id,
		nil,
		nil,
		&node,
	)
	if err != nil {
		var httpErr *HTTPError
		if errors.As(err, &httpErr) &&
			httpErr.StatusCode == http.StatusNotFound {
			return corecoordinator.Node{}, corecoordinator.ErrNodeNotFound
		}

		return corecoordinator.Node{}, err
	}

	return node, nil
}
