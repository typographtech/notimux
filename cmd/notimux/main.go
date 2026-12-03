// Command notimux runs the notification muxer.
//
// Usage:
//
//	notimux [serve] [flags]   run the server (default command)
//	notimux version           print the version
//
// Flags override NOTIMUX_* environment variables (see internal/config).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/typograph/notimux/internal/api"
	"github.com/typograph/notimux/internal/bus"
	"github.com/typograph/notimux/internal/config"
	"github.com/typograph/notimux/internal/store"
)

// version is set at build time via -ldflags "-X main.version=...".
var version = "dev"

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "serve":
			if err := serve(os.Args[2:]); err != nil {
				fmt.Fprintln(os.Stderr, "notimux:", err)
				os.Exit(1)
			}
			return
		case "version":
			fmt.Printf("notimux %s\n", version)
			return
		default:
			fmt.Fprintf(os.Stderr, "notimux: unknown command %q\n\n", os.Args[1])
			usage()
			os.Exit(2)
		}
	}
	if err := serve(nil); err != nil {
		fmt.Fprintln(os.Stderr, "notimux:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `usage:
  notimux [serve] [flags]   run the server (default command)
  notimux version           print the version

flags override NOTIMUX_* environment variables.
`)
}

func serve(args []string) error {
	cfg, err := config.FromEnv()
	if err != nil {
		return err
	}

	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	addr := fs.String("addr", cfg.Addr, "HTTP listen address")
	baseURL := fs.String("base-url", cfg.BaseURL, "externally reachable base URL (used to build webhook URLs)")
	dbPath := fs.String("db", cfg.DBPath, "SQLite database file")
	natsURL := fs.String("nats-url", cfg.NATSURL, "external NATS URL; empty runs an embedded server")
	jsDir := fs.String("jsdir", cfg.JSDir, "embedded JetStream storage directory")
	invite := fs.String("invite-code", cfg.InviteCode, "registration invite code; empty means open registration")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg.Addr, cfg.BaseURL, cfg.DBPath = *addr, *baseURL, *dbPath
	cfg.NATSURL, cfg.JSDir, cfg.InviteCode = *natsURL, *jsDir, *invite

	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	st, err := store.OpenSQLite(ctx, cfg.DBPath)
	if err != nil {
		return err
	}
	defer st.Close()
	st.SetLogger(log)
	if err := st.Migrate(ctx); err != nil {
		return err
	}

	busCfg := bus.Config{
		RetentionAge:      cfg.RetentionAge,
		RetentionMaxBytes: cfg.RetentionMaxBytes,
		MaxStoreBytes:     cfg.JSMaxStoreBytes,
	}
	var b *bus.Bus
	if cfg.NATSURL == "" {
		b, err = bus.RunEmbedded(cfg.JSDir, busCfg)
		if err != nil {
			return err
		}
		log.Info("embedded NATS running", "jetstream_dir", cfg.JSDir)
	} else {
		b, err = bus.ConnectExternal(cfg.NATSURL, busCfg)
		if err != nil {
			return err
		}
		log.Info("connected to NATS", "url", cfg.NATSURL)
	}
	defer b.Close()

	httpSrv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           api.New(cfg, st, log).Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() { errCh <- httpSrv.ListenAndServe() }()
	log.Info("notimux listening",
		"addr", cfg.Addr,
		"base_url", cfg.BaseURL,
		"version", version,
		"open_registration", cfg.InviteCode == "",
	)

	select {
	case err := <-errCh:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
		log.Info("shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return httpSrv.Shutdown(shutdownCtx)
	}
	return nil
}
