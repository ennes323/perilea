package cli

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

type checkoutResult struct {
	RunID          string `json:"run_id"`
	Dir            string `json:"dir"`
	FilesExtracted int    `json:"files_extracted"`
}

func (c *hubCLI) checkout() *cobra.Command {
	var dir string
	cmd := &cobra.Command{
		Use:   "checkout <run>",
		Short: "Extract a run's code snapshot to a local directory",
		Args:  cobra.ExactArgs(1),
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
			ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
			defer stop()
			if dir == "" {
				return nil, invalidArg("--dir must be a nonempty path")
			}
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return nil, err
			}
			count, err := transport.ExtractCheckout(ctx, client, args[0], dir)
			if err != nil {
				return nil, fmt.Errorf("checkout %q: %w", args[0], err)
			}
			return checkoutResult{RunID: args[0], Dir: dir, FilesExtracted: count}, nil
		}),
	}
	cmd.Flags().StringVar(&dir, "dir", "", "Local destination directory")
	_ = cmd.MarkFlagRequired("dir")
	return cmd
}

type artifactFetchResult struct {
	RunID string `json:"run_id"`
	Name  string `json:"name"`
	Path  string `json:"path"`
}

func (c *hubCLI) artifacts() *cobra.Command {
	cmd := &cobra.Command{Use: "artifact", Short: "List, protect, and download run artifacts"}
	cmd.AddCommand(&cobra.Command{
		Use:   "list <run>",
		Short: "List artifacts produced by a run",
		Args:  cobra.ExactArgs(1),
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
			return client.ListArtifacts(ctx, args[0])
		}),
	})
	for _, operation := range []struct {
		name   string
		short  string
		pinned bool
	}{
		{"pin", "Protect an artifact from garbage collection", true},
		{"unpin", "Remove an artifact's pin", false},
	} {
		var id string
		pin := &cobra.Command{
			Use:   operation.name + " <run>:<name> | --id <artifact-id>",
			Short: operation.short,
			Args: func(cmd *cobra.Command, args []string) error {
				if cmd.Flags().Changed("id") {
					if len(args) == 0 && strings.TrimSpace(id) != "" {
						return nil
					}
				} else if len(args) == 1 {
					return nil
				}
				return fmt.Errorf("%w: provide either <run>:<name> or --id <artifact-id>", domain.ErrInvalidArgument)
			},
			RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
				req := transport.PinArtifactRequest{ArtifactID: id, Pinned: operation.pinned}
				if len(args) > 0 {
					runID, name, err := splitArtifact(args[0])
					if err != nil {
						return nil, err
					}
					req.RunID, req.Name = runID, name
				}
				return client.PinArtifact(ctx, req)
			}),
		}
		pin.Flags().StringVar(&id, "id", "", "Artifact ID")
		cmd.AddCommand(pin)
	}
	var out string
	fetch := &cobra.Command{
		Use:   "fetch <run>:<name>",
		Short: "Download an artifact to the local filesystem",
		Args:  cobra.ExactArgs(1),
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
			ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
			defer stop()
			runID, name, err := splitArtifact(args[0])
			if err != nil {
				return nil, err
			}
			target := out
			if target == "" {
				target = filepath.Base(name)
				if target == "." || target == ".." || target == string(filepath.Separator) {
					return nil, invalidArg("no filename in artifact name %q; provide --out", name)
				}
			}
			if err := transport.FetchArtifactFile(ctx, client, runID, name, target, nil); err != nil {
				return nil, err
			}
			return artifactFetchResult{RunID: runID, Name: name, Path: target}, nil
		}),
	}
	fetch.Flags().StringVar(&out, "out", "", "Local output file (defaults to the artifact basename)")
	cmd.AddCommand(fetch)
	cmd.AddCommand(&cobra.Command{
		Use:   "pull <run>:<name>",
		Short: "Copy an artifact from a Worker to the Hub",
		Args:  cobra.ExactArgs(1),
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
			runID, name, err := splitArtifact(args[0])
			if err != nil {
				return nil, err
			}
			if err := client.RequireCapability(ctx, transport.CapabilityArtifactProtection); err != nil {
				return nil, err
			}
			return client.PullArtifact(ctx, transport.PullArtifactRequest{RunID: runID, Name: name})
		}),
	})
	return cmd
}

func splitArtifact(target string) (string, string, error) {
	runID, name, ok := strings.Cut(target, ":")
	if !ok || runID == "" || name == "" {
		return "", "", invalidArg("expected <run>:<name>, got %q", target)
	}
	return runID, name, nil
}
