package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"minigo/internal/disk"
	"minigo/internal/node"
)

type registerRequest struct {
	ID         string    `json:"id"`
	Address    string    `json:"address"`
	DataDir    string    `json:"data_dir"`
	TotalBytes int64     `json:"total_bytes"`
	FreeBytes  int64     `json:"free_bytes"`
	ObservedAt time.Time `json:"observed_at"`
}
type heartbeatRequest struct {
	FreeBytes  int64     `json:"free_bytes"`
	ObservedAt time.Time `json:"observed_at"`
}

func main() {
	listen := flag.String("listen", ":19001", "Storage Node HTTP listen address")
	dataDir := flag.String("data", "./data", "Storage data directory")
	nodeID := flag.String("id", "node-1", "Unique Storage Node ID")
	address := flag.String("address", "http://localhost:19001", "Public Storage Node address")
	coordinatorURL := flag.String("coordinator", "http://localhost:19000", "Coordinator URL")

	flag.Parse()

	absoluteDataDir, err := filepath.Abs(*dataDir)
	if err != nil {
		log.Fatalf("Invalid storage directory: %v", err)
	}

	if err := os.MkdirAll(absoluteDataDir, 0755); err != nil {
		log.Fatalf("Cannot create storage directory: %v", err)
	}

	engine, err := disk.New(absoluteDataDir)
	if err != nil {
		log.Fatalf("Storage engine initialization failed: %v", err)
	}
	defer engine.Close()
	handler, err := node.New(engine)
	if err != nil {
		log.Fatalf("Storage node initialization failed: %v", err)
	}

	server := &http.Server{
		Addr:              *listen,
		Handler:           handler,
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

	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatalf("Storage Node listener failed: %v", err)
	}

	log.Printf("minigo Storage Node listening on %s", *listen)
	log.Printf("Storage directory: %s", absoluteDataDir)

	go func() {
		if err := server.Serve(listener); err != nil &&
			!errors.Is(err, http.ErrServerClosed) {
			log.Printf("Storage Node server failed: %v", err)
			stop()
		}
	}()

	go runCoordinatorAgent(
		ctx,
		*coordinatorURL,
		*nodeID,
		*address,
		absoluteDataDir,
	)

	<-ctx.Done()

	shutdownCtx, cancel := context.WithTimeout(
		context.Background(),
		15*time.Second,
	)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("Storage Node shutdown error: %v", err)
	}

	log.Println("Storage Node stopped.")
}

func runCoordinatorAgent(
	ctx context.Context,
	coordinatorURL string,
	nodeID string,
	address string,
	dataDir string,
) {
	client := &http.Client{
		Timeout: 5 * time.Second,
	}

	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	registered := false

	for {
		if !registered {
			if err := registerNode(
				ctx,
				client,
				coordinatorURL,
				nodeID,
				address,
				dataDir,
			); err != nil {
				log.Printf("Coordinator registration failed: %v", err)
			} else {
				log.Printf("Storage Node registered with Coordinator: %s", nodeID)
				registered = true
			}
		} else {
			if err := sendHeartbeat(
				ctx,
				client,
				coordinatorURL,
				nodeID,
				dataDir,
			); err != nil {
				log.Printf("Heartbeat failed: %v", err)
				registered = false
			} else {
				log.Printf("Heartbeat sent: %s", nodeID)
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func registerNode(
	ctx context.Context,
	client *http.Client,
	coordinatorURL string,
	nodeID string,
	address string,
	dataDir string,
) error {
	total, free, err := node.DiskCapacity(dataDir)
	if err != nil {
		return fmt.Errorf("read disk capacity: %w", err)
	}
	observedAt := time.Now().UTC()
	payload := registerRequest{
		ID:         nodeID,
		Address:    address,
		DataDir:    dataDir,
		TotalBytes: total,
		FreeBytes:  free,
		ObservedAt: observedAt,
	}

	endpoint := coordinatorURL + "/nodes/register"

	return postJSON(ctx, client, endpoint, payload)
}
func sendHeartbeat(
	ctx context.Context,
	client *http.Client,
	coordinatorURL string,
	nodeID string,
	dataDir string,
) error {
	_, free, err := node.DiskCapacity(dataDir)
	if err != nil {
		return fmt.Errorf("read disk capacity: %w", err)
	}

	observedAt := time.Now().UTC()

	payload := heartbeatRequest{
		FreeBytes:  free,
		ObservedAt: observedAt,
	}

	endpoint := coordinatorURL + "/nodes/" +
		url.PathEscape(nodeID) + "/heartbeat"

	return putJSON(ctx, client, endpoint, payload)
}

func postJSON(
	ctx context.Context,
	client *http.Client,
	endpoint string,
	payload any,
) error {
	return sendJSON(ctx, client, http.MethodPost, endpoint, payload)
}

func putJSON(
	ctx context.Context,
	client *http.Client,
	endpoint string,
	payload any,
) error {
	return sendJSON(ctx, client, http.MethodPut, endpoint, payload)
}

func sendJSON(
	ctx context.Context,
	client *http.Client,
	method string,
	endpoint string,
	payload any,
) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(
		ctx,
		method,
		endpoint,
		bytes.NewReader(body),
	)
	if err != nil {
		return err
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("Coordinator returned HTTP %d", resp.StatusCode)
	}

	return nil
}
