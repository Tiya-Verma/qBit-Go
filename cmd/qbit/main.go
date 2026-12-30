package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/tiyaverma/qbit-go/internal/api"
	"github.com/tiyaverma/qbit-go/internal/engine"
)

func main() {
	var (
		port        = flag.Int("port", 8080, "HTTP API port")
		listenPort  = flag.Int("listen-port", 6881, "TCP port for peer connections")
		downloadDir = flag.String("download-dir", ".", "default download directory")
		dhtEnabled  = flag.Bool("dht", true, "enable DHT")
		maxConns    = flag.Int("max-connections", 200, "global peer connection cap")
		dbPath      = flag.String("db-path", "qbit.db", "path to the bbolt state database")
	)
	flag.Parse()

	if err := os.MkdirAll(*downloadDir, 0o755); err != nil {
		log.Fatalf("cannot create download dir: %v", err)
	}

	cfg := &engine.Config{
		ListenPort:     *listenPort,
		APIPort:        *port,
		DownloadDir:    *downloadDir,
		MaxConnections: *maxConns,
		MaxPerTorrent:  50,
		DHTEnabled:     *dhtEnabled,
		PEXEnabled:     true,
		DBPath:         *dbPath,
	}

	eng, err := engine.New(cfg)
	if err != nil {
		log.Fatalf("engine init: %v", err)
	}
	defer eng.Shutdown()

	if err := eng.RestoreFromDB(); err != nil {
		log.Printf("warn: restore from db: %v", err)
	}

	// Credentials come from the environment rather than flags so they don't
	// show up in `ps` output or shell history.
	authUser := os.Getenv("QBIT_USER")
	if authUser == "" {
		authUser = "admin"
	}
	authPass := os.Getenv("QBIT_PASSWORD")
	if authPass == "" {
		log.Printf("warn: QBIT_PASSWORD is not set; the web UI and API are unauthenticated")
	}

	srv := api.New(eng)
	httpServer := &http.Server{
		Addr:    fmt.Sprintf(":%d", *port),
		Handler: api.BasicAuth(authUser, authPass, srv.Handler()),
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("qbit-go listening on :%d", *port)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down...")
	httpServer.Shutdown(context.Background()) //nolint:errcheck
}
