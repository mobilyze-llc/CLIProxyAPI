//go:build unix

package main

import (
	"context"
	"errors"
	"flag"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/t3failover"
	"github.com/sirupsen/logrus"
)

func main() {
	if err := run(); err != nil {
		logrus.Error(err)
		os.Exit(1)
	}
}
func run() error {
	path := os.Getenv("T3_AGY_FAILOVER_CONFIG")
	if path == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return errors.New("cannot determine home directory")
		}
		path = filepath.Join(home, ".config", "t3-agy-failover", "config.json")
	}
	flag.StringVar(&path, "config", path, "path to private JSON configuration")
	flag.Parse()
	c, errConfig := t3failover.LoadConfig(path)
	if errConfig != nil {
		return errConfig
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	controller := t3failover.New(c)
	server := http.Server{Addr: c.HealthAddr, Handler: controller}
	done := make(chan struct{})
	go func() {
		controller.Run(ctx)
		close(done)
	}()
	context.AfterFunc(ctx, func() {
		if errClose := server.Close(); errClose != nil {
			logrus.Warn("health server close failed")
		}
	})
	errServe := server.ListenAndServe()
	stop()
	<-done
	if !errors.Is(errServe, http.ErrServerClosed) {
		return errors.New("health listener failed")
	}
	return nil
}
