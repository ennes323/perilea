package cli

import (
	"context"
	"fmt"
	"path/filepath"

	"github.com/spf13/cobra"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

func (c *hubCLI) workspace() *cobra.Command {
	var open transport.OpenWorkspaceRequest
	openCmd := &cobra.Command{
		Use:   "open <exp>/<var>",
		Short: "Open a detached worktree of the experiment repository for a variant",
		Args:  cobra.ExactArgs(1),
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
			req := open
			var err error
			if req.ExperimentName, req.VariantName, err = splitWorkspaceTarget(args[0]); err != nil {
				return nil, err
			}
			if req.Revision < 0 {
				return nil, fmt.Errorf("%w: --rev must be nonnegative, got %d", domain.ErrInvalidArgument, req.Revision)
			}
			if req.Dir != "" {
				// The Hub resolves paths from its own directory.
				if req.Dir, err = filepath.Abs(req.Dir); err != nil {
					return nil, err
				}
			}
			return client.OpenWorkspace(ctx, req)
		}),
	}
	openFlags := openCmd.Flags()
	openFlags.StringVar(&open.Dir, "dir", "", "Worktree directory (default: next to the experiment repository)")
	openFlags.StringVar(&open.SourceRef, "ref", "", "Start from this Git ref")
	openFlags.IntVar(&open.Revision, "rev", 0, "Start from this saved variant revision")
	openCmd.MarkFlagsMutuallyExclusive("ref", "rev")

	list := &cobra.Command{
		Use:   "list <exp>",
		Short: "List the Perilea worktrees of an experiment repository",
		Args:  cobra.ExactArgs(1),
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
			return client.ListWorkspaces(ctx, args[0])
		}),
	}

	var closeReq transport.CloseWorkspaceRequest
	closeCmd := &cobra.Command{
		Use:   "close <exp>/<var>",
		Short: "Remove a Perilea worktree after the safety checks pass",
		Args:  cobra.ExactArgs(1),
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
			req := closeReq
			var err error
			if req.ExperimentName, req.VariantName, err = splitWorkspaceTarget(args[0]); err != nil {
				return nil, err
			}
			return client.CloseWorkspace(ctx, req)
		}),
	}
	closeFlags := closeCmd.Flags()
	closeFlags.BoolVar(&closeReq.DiscardDirty, "discard-dirty", false, "Allow losing uncommitted changes")
	closeFlags.BoolVar(&closeReq.DiscardIgnored, "discard-ignored", false, "Allow losing gitignored files")

	workspace := &cobra.Command{Use: "workspace", Short: "Manage variant worktrees"}
	workspace.AddCommand(openCmd, list, closeCmd)
	return workspace
}

func splitWorkspaceTarget(target string) (string, string, error) {
	exp, variant, err := splitVariant(target)
	if err != nil {
		return "", "", fmt.Errorf("%w: %v", domain.ErrInvalidArgument, err)
	}
	return exp, variant, nil
}
