package coordinator

import (
	"context"
	"errors"
	"net/http"

	corecoordinator "minigo/internal/coordinator"
)

var _ interface {
	Reserve(
		ctx context.Context,
		objectKey string,
		requiredBytes int64,
		replicas int,
	) (corecoordinator.Reservation, []corecoordinator.Node, error)

	CommitReservation(
		ctx context.Context,
		id string,
	) (corecoordinator.Reservation, error)

	CancelReservation(ctx context.Context, id string) error
} = (*Client)(nil)

func (c *Client) Reserve(
	ctx context.Context,
	objectKey string,
	requiredBytes int64,
	replicas int,
) (corecoordinator.Reservation, []corecoordinator.Node, error) {
	request := struct {
		ObjectKey     string `json:"object_key"`
		RequiredBytes int64  `json:"required_bytes"`
		Replicas      int    `json:"replicas"`
	}{
		ObjectKey:     objectKey,
		RequiredBytes: requiredBytes,
		Replicas:      replicas,
	}

	var response struct {
		Reservation corecoordinator.Reservation `json:"reservation"`
		Nodes       []struct {
			ID        string `json:"id"`
			Address   string `json:"address"`
			FreeBytes int64  `json:"free_bytes"`
		} `json:"nodes"`
	}

	err := c.do(
		ctx,
		http.MethodPost,
		"reservations",
		request,
		nil,
		&response,
	)
	if err != nil {
		var httpErr *HTTPError
		if errors.As(err, &httpErr) {
			switch httpErr.StatusCode {
			case http.StatusBadRequest:
				return corecoordinator.Reservation{}, nil,
					corecoordinator.ErrInvalidPlacementRequest
			case http.StatusServiceUnavailable:
				return corecoordinator.Reservation{}, nil,
					corecoordinator.ErrInsufficientNodes
			}
		}

		return corecoordinator.Reservation{}, nil, err
	}

	nodes := make([]corecoordinator.Node, 0, len(response.Nodes))
	for _, node := range response.Nodes {
		nodes = append(nodes, corecoordinator.Node{
			ID:        node.ID,
			Address:   node.Address,
			FreeBytes: node.FreeBytes,
		})
	}

	return response.Reservation, nodes, nil
}

func (c *Client) CommitReservation(
	ctx context.Context,
	id string,
) (corecoordinator.Reservation, error) {
	var reservation corecoordinator.Reservation

	err := c.do(
		ctx,
		http.MethodPost,
		"reservations/"+id+"/commit",
		nil,
		nil,
		&reservation,
	)
	if err != nil {
		var httpErr *HTTPError
		if errors.As(err, &httpErr) {
			switch httpErr.StatusCode {
			case http.StatusNotFound:
				return corecoordinator.Reservation{}, corecoordinator.ErrReservationNotFound
			case http.StatusConflict:
				return corecoordinator.Reservation{}, corecoordinator.ErrReservationNotPending
			}
		}

		return corecoordinator.Reservation{}, err
	}

	return reservation, nil
}

func (c *Client) CancelReservation(
	ctx context.Context,
	id string,
) error {
	err := c.do(
		ctx,
		http.MethodDelete,
		"reservations/"+id,
		nil,
		nil,
		nil,
	)
	if err != nil {
		var httpErr *HTTPError
		if errors.As(err, &httpErr) {
			switch httpErr.StatusCode {
			case http.StatusNotFound:
				return corecoordinator.ErrReservationNotFound
			case http.StatusConflict:
				return corecoordinator.ErrReservationNotPending
			}
		}

		return err
	}

	return nil
}
