// Command fake-signals serves signalstest's in-memory turf.Signals endpoint
// for one drift source, for tests that run the watcher out of process (in a
// container, against a cluster). It serves the source's Post and WatchSet on
// the engine's paths, and an admin surface under /admin/ (signalstest.Server
// Admin): PUT /admin/watch-set to change the watch set, GET /admin/received to
// read back every request it saw, headers included.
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
	"strings"
	"syscall"
	"time"

	"github.com/turfbuild/turf-watcher-kubernetes/watcher"
	"github.com/turfbuild/turf-watcher-kubernetes/watcher/signalstest"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "fake-signals:", err)
		os.Exit(1)
	}
}

func run() error {
	addr := flag.String("address", ":8090", "listen address")
	source := flag.String("source", "", "the drift source served")
	scopesOff := flag.Bool("scopes-off", false, "serve the unscoped paths")
	watchSet := flag.String("watch-set", "", "a JSON file holding a watch set ({provider, built?, items}) or an array of them")
	providers := flag.String("providers", "", "comma-separated provider types the source is registered for; empty registers it for every type")
	flag.Parse()
	if !watcher.ValidSourceName(*source) {
		return fmt.Errorf("--source %q is not a drift source name", *source)
	}
	srv := signalstest.New(*source, *scopesOff)
	if *providers != "" {
		srv.SetRegistered(true, strings.Split(*providers, ",")...)
	}
	if *watchSet != "" {
		if err := srv.LoadWatchSetFile(*watchSet); err != nil {
			return err
		}
	}
	mux := http.NewServeMux()
	mux.Handle("/admin/", srv.Admin())
	mux.Handle("/", srv)
	hs := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = hs.Shutdown(sctx)
	}()
	slog.Info("serving", "address", *addr, "source", *source, "scopes_off", *scopesOff)
	if err := hs.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
