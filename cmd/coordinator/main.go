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

	"minigo/internal/coordinator"
)

func main() {
	listen := flag.String("listen", ":19000", "Coordinator HTTP listen address")

	objectIndexPath := flag.String(
		"object-index",
		"./data/coordinator/objects.json",
		"Path to persistent object index",
	)
	reservationIndexPath := flag.String(
		"reservation-index",
		"./data/coordinator/reservations.json",
		"Path to persistent reservation index",
	)
	flag.Parse()

	registry, err := coordinator.NewWithIndexes(
		*objectIndexPath,
		*reservationIndexPath,
	)
	if err != nil {
		log.Fatalf("Coordinator initialization failed: %v", err)
	}

	go registry.Run(context.Background(), 5*time.Second)

	server := &http.Server{
		Addr:              *listen,
		Handler:           registry,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	go func() {
		log.Printf("minigo Coordinator listening on %s", *listen)

		if err := server.ListenAndServe(); err != nil &&
			!errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("Coordinator server failed: %v", err)
		}
	}()

	<-ctx.Done()

	shutdownCtx, cancel := context.WithTimeout(
		context.Background(),
		15*time.Second,
	)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("Coordinator shutdown error: %v", err)
	}

	log.Println("Coordinator stopped.")
}
