package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	coordinatorclient "minigo/internal/clients/coordinator"
	objectservice "minigo/internal/services/object"
	"minigo/internal/web/routes"
)

func main() {
	listen := flag.String(
		"listen",
		":18080",
		"Web API HTTP listen address",
	)

	coordinatorURL := flag.String(
		"coordinator",
		"http://localhost:19000",
		"Coordinator API base URL",
	)

	flag.Parse()

	coordinatorClient, err := coordinatorclient.NewClient(
		*coordinatorURL,
		nil,
	)
	if err != nil {
		log.Fatalf("Coordinator client initialization failed: %v", err)
	}

	storageNodeClient := objectservice.NewHTTPStorageNodeClient(
		&http.Client{Timeout: 0},
	)

	objects, err := objectservice.NewObjectService(
		coordinatorClient,
		coordinatorClient,
		coordinatorClient,
		storageNodeClient,
	)
	if err != nil {
		log.Fatalf("Object service initialization failed: %v", err)
	}
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	recoveryCtx, recoveryCancel := context.WithTimeout(
		ctx,
		30*time.Second,
	)

	if err := objects.RecoverDeletions(recoveryCtx); err != nil {
		log.Printf("Object deletion recovery failed: %v", err)
	}

	recoveryCancel()
	handler, err := routes.New(objects)
	if err != nil {
		log.Fatalf("Web API router initialization failed: %v", err)
	}

	server := &http.Server{
		Addr:              *listen,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}
	go func() {
		log.Printf("minigo Web API listening on %s", *listen)

		if err := server.ListenAndServe(); err != nil &&
			!errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("Web API server failed: %v", err)
		}
	}()

	<-ctx.Done()

	shutdownCtx, cancel := context.WithTimeout(
		context.Background(),
		15*time.Second,
	)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("Web API shutdown error: %v", err)
	}

	log.Println("Web API stopped.")
}
