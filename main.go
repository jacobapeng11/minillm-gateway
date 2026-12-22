package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	path := flag.String("config", "gateway.yaml", "path to YAML configuration")
	check := flag.Bool("check", false, "validate configuration and exit")
	flag.Parse()
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	cfg, err := readConfig(*path)
	if err != nil {
		slog.Error("configuration rejected", "reason", err)
		os.Exit(1)
	}
	if *check {
		slog.Info("configuration valid")
		return
	}
	gw := new(service)
	gw.live.Store(cfg)
	srv := &http.Server{Addr: cfg.cfg.Listen, Handler: gw, ReadHeaderTimeout: 8 * time.Second, ReadTimeout: 60 * time.Second, IdleTimeout: 75 * time.Second, MaxHeaderBytes: 65536}
	signals := make(chan os.Signal, 4)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM, syscall.Signal(1))
	go func() {
		if e := srv.ListenAndServe(); e != nil && e != http.ErrServerClosed {
			slog.Error("listener failed", "reason", e)
			os.Exit(1)
		}
	}()
	slog.Info("listening", "address", srv.Addr)
	for sig := range signals {
		if sig == syscall.Signal(1) {
			next, e := readConfig(*path)
			if e != nil || next.cfg.Listen != srv.Addr {
				slog.Error("reload rejected", "reason", e)
				continue
			}
			old := gw.live.Swap(next)
			for _, r := range old.routes {
				r.http.CloseIdleConnections()
			}
			slog.Info("configuration reloaded")
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		err = srv.Shutdown(ctx)
		cancel()
		if err != nil {
			slog.Warn("drain incomplete")
		}
		return
	}
}
