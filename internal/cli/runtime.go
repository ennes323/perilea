package cli

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

type HubStartOptions struct {
	HubHome           string
	Version           string
	DistDir           string
	PollInterval      time.Duration
	DisconnectTimeout time.Duration
}

type WorkerStartOptions struct {
	WorkRoot string
}

type MCPStartOptions struct {
	HubHome string
	HubAddr string
	Version string
}

type Runtime struct {
	RunHub    func(context.Context, HubStartOptions) error
	RunWorker func(context.Context, WorkerStartOptions) error
	RunShim   func(context.Context, string) error
	RunMCP    func(context.Context, MCPStartOptions) error
	SkillFS   fs.FS
}

func defaultHome(component string) string {
	if home := os.Getenv("PERILEA_HOME"); home != "" {
		return filepath.Join(home, component)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".perilea", component)
}

func validateServiceSocket(path string) error {
	return validateSocketPath(path, true)
}

func validateSocketPath(path string, portable bool) error {
	abs, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	// Keep generated service paths portable even on hosts with longer sun_path.
	if portable && len(abs) > 104 {
		return fmt.Errorf("%w: Unix socket path %q is %d bytes (portable limit 104 bytes), shorten the Hub home (--home or --hub-home) or Worker root (--root or --work-root)", domain.ErrInvalidArgument, abs, len(abs))
	}
	return transport.ValidateUnixSocketPath(abs)
}

func hubCommand(version string, hubHome *string, run func(context.Context, HubStartOptions) error) *cobra.Command {
	var opts HubStartOptions
	var home string
	var foreground bool
	start := &cobra.Command{
		Use:   "start",
		Short: "Run the Hub in the foreground",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if !foreground {
				return fmt.Errorf("%w: --foreground=false is unsupported because the Hub always runs in the foreground. Use 'perilea up' or systemd for background service", domain.ErrInvalidArgument)
			}
			if run == nil {
				return fmt.Errorf("Hub runtime is unavailable")
			}
			opts.HubHome = *hubHome
			if cmd.Flags().Changed("home") {
				opts.HubHome = home
			}
			if opts.HubHome == "" {
				return fmt.Errorf("Hub home is required")
			}
			if err := validateSocketPath(filepath.Join(opts.HubHome, "hub.sock"), false); err != nil {
				return err
			}
			opts.Version = version
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return run(ctx, opts)
		},
	}
	start.Flags().BoolVar(&foreground, "foreground", true, "Run in the foreground")
	_ = start.Flags().MarkDeprecated("foreground", "the Hub always runs in the foreground")
	start.Flags().StringVar(&home, "home", *hubHome, "Hub home directory")
	start.Flags().StringVar(&opts.DistDir, "dist-dir", os.Getenv("PERILEA_DIST_DIR"), "Directory containing dist binaries perilea-<os>-<arch>")
	start.Flags().DurationVar(&opts.PollInterval, "poll-interval", 15*time.Second, "Worker polling interval")
	start.Flags().DurationVar(&opts.DisconnectTimeout, "disconnect-timeout", time.Minute, "Worker disconnect timeout")
	hub := &cobra.Command{Use: "hub", Short: "Manage the Hub"}
	hub.AddCommand(start, hubInstallCommand(hubHome))
	return hub
}

func workerCommand(run func(context.Context, WorkerStartOptions) error) *cobra.Command {
	var opts WorkerStartOptions
	start := &cobra.Command{
		Use:   "start",
		Short: "Run a Worker in the foreground",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if run == nil {
				return fmt.Errorf("Worker runtime is unavailable")
			}
			if opts.WorkRoot == "" {
				return fmt.Errorf("Worker root is required")
			}
			if err := validateSocketPath(transport.WorkerSocketPath(opts.WorkRoot), false); err != nil {
				return err
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return run(ctx, opts)
		},
	}
	start.Flags().StringVar(&opts.WorkRoot, "root", defaultHome("worker"), "Worker root directory")

	var root string
	dial := &cobra.Command{
		Use:   "dial-stdio",
		Short: "Proxy standard input and output to the Worker socket",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)
			defer stop()
			return transport.ProxyStdio(ctx, transport.WorkerSocketPath(root), cmd.InOrStdin(), cmd.OutOrStdout())
		},
	}
	dial.Flags().StringVar(&root, "root", defaultHome("worker"), "Worker root directory")

	worker := &cobra.Command{Use: "worker", Short: "Manage a Worker"}
	worker.AddCommand(start, dial, workerInstallCommand(defaultHome("worker")))
	return worker
}

func mcpCommand(version string, hubHome *string, run func(context.Context, MCPStartOptions) error) *cobra.Command {
	var hubAddr string
	cmd := &cobra.Command{
		Use:   "mcp",
		Short: "Serve the Perilea MCP tools over stdio",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if run == nil {
				return fmt.Errorf("MCP runtime is unavailable")
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return run(ctx, MCPStartOptions{HubHome: *hubHome, HubAddr: hubAddr, Version: version})
		},
	}
	cmd.Flags().StringVar(&hubAddr, "hub", "", "Hub address")
	return cmd
}

func shimCommand(run func(context.Context, string) error) *cobra.Command {
	var runDir string
	shim := &cobra.Command{
		Use:    "shim",
		Hidden: true,
		Args:   cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if run == nil {
				return fmt.Errorf("shim runtime is unavailable")
			}
			if runDir == "" {
				return fmt.Errorf("run directory is required")
			}
			return run(cmd.Context(), runDir)
		},
	}
	shim.Flags().StringVar(&runDir, "run-dir", "", "Run directory")
	_ = shim.MarkFlagRequired("run-dir")
	return shim
}
