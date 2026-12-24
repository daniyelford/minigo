package routes

import (
	"errors"
	"log"
	"net/http"

	objectservice "minigo/internal/services/object"
	"minigo/internal/web/controllers"
	"minigo/internal/web/middleware"
)

var ErrNilObjectService = errors.New("object service is required")

// New creates the customer-facing Web API router.
func New(objects objectservice.Service) (http.Handler, error) {
	if objects == nil {
		return nil, ErrNilObjectService
	}

	objectController, err := controllers.NewObjectController(objects)
	if err != nil {
		return nil, err
	}

	mux := http.NewServeMux()

	mux.HandleFunc("GET /health", func(
		w http.ResponseWriter,
		r *http.Request,
	) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	mux.HandleFunc("PUT /objects/{key...}", objectController.Upload)
	mux.HandleFunc("GET /objects/{key...}", objectController.Download)
	mux.HandleFunc("HEAD /objects/{key...}", objectController.Stat)
	mux.HandleFunc("DELETE /objects/{key...}", objectController.Delete)
	return middleware.RequestID(
		middleware.AccessLog(
			log.Default(),
			middleware.Recovery(mux),
		),
	), nil
}
