package main

import (
	"context"
	"errors"
	"os"
	"runtime/debug"
	"time"

	"github.com/ennes323/perilea/internal/cli"
	"github.com/ennes323/perilea/internal/hub"
	"github.com/ennes323/perilea/internal/mcp"
	"github.com/ennes323/perilea/internal/worker"
	"github.com/ennes323/perilea/skills"
)

var version = "dev"

func buildVersion(v string) string {
	if v != "" && v != "dev" {
		return v
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		if tag := info.Main.Version; tag != "" && tag != "(devel)" {
			return tag
		}
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" && setting.Value != "" {
				return setting.Value
			}
		}
	}
	return "dev"
}

func main() {
	version = buildVersion(version)
	rt := cli.Runtime{RunHub: runHub, RunWorker: runWorker, RunShim: worker.RunShim, RunMCP: runMCP, SkillFS: skills.PerileaFS}
	if err := cli.Execute(cli.NewRootCmdWithRuntime(version, rt), os.Args[1:]); err != nil {
		os.Exit(1)
	}
}

func runMCP(ctx context.Context, opts cli.MCPStartOptions) error {
	return mcp.ServeStdioForHub(ctx, opts.HubHome, opts.HubAddr, opts.Version)
}

func runHub(ctx context.Context, opts cli.HubStartOptions) error {
	h, err := hub.Open(ctx, hub.Config{
		HubHome: opts.HubHome, Version: opts.Version, PollInterval: opts.PollInterval,
		DisconnectTimeout: opts.DisconnectTimeout, DistDir: opts.DistDir,
	})
	if err != nil {
		return err
	}
	defer h.Close()
	return h.Serve(ctx)
}

func runWorker(ctx context.Context, opts cli.WorkerStartOptions) error {
	w, err := worker.New(worker.Config{WorkRoot: opts.WorkRoot, Version: version})
	if err != nil {
		return err
	}
	defer w.Close()
	if err := w.Start(ctx); err != nil {
		return err
	}

	serveDone := make(chan error, 1)
	go func() { serveDone <- w.Serve() }()
	select {
	case err := <-serveDone:
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		err := w.Shutdown(shutdownCtx)
		return errors.Join(err, <-serveDone)
	}
}
