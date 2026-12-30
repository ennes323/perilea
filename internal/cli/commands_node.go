package cli

import (
	"context"
	"errors"
	"fmt"

	"github.com/spf13/cobra"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

type NodeUpgradeBatchResult struct {
	Results  []transport.ManageNodeResponse `json:"results"`
	Failures []NodeUpgradeFailure           `json:"failures,omitempty"`
}

type NodeUpgradeFailure struct {
	Node  string `json:"node"`
	Error string `json:"error"`
}

func (c *hubCLI) nodeCommands() []*cobra.Command {
	var commands []*cobra.Command
	for _, operation := range []struct {
		action transport.NodeAction
		short  string
	}{
		{transport.NodeActionDrain, "Stop scheduling new runs on a node"},
		{transport.NodeActionUndrain, "Resume scheduling runs on a node"},
		{transport.NodeActionRetire, "Retire a Worker node"},
	} {
		commands = append(commands, &cobra.Command{
			Use:   string(operation.action) + " <name>",
			Short: operation.short,
			Args:  cobra.ExactArgs(1),
			RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
				return client.ManageNode(ctx, transport.ManageNodeRequest{Action: operation.action, Name: args[0]})
			}),
		})
	}

	var policy string
	teardown := &cobra.Command{
		Use:   "teardown <name>",
		Short: "Retrieve artifacts and tear down an ephemeral Worker node",
		Args:  cobra.ExactArgs(1),
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
			artifactPolicy := domain.ArtifactPullPolicy(policy)
			if !artifactPolicy.Valid() {
				return nil, invalidArg("invalid --policy %q (expected pull_best, pull_all, pull_pinned, or none)", policy)
			}
			return client.ManageNode(ctx, transport.ManageNodeRequest{
				Action: transport.NodeActionTeardown, Name: args[0], ArtifactPolicy: artifactPolicy,
			})
		}),
	}
	teardown.Flags().StringVar(&policy, "policy", string(domain.ArtifactPullPolicyBest), "Artifact retrieval policy before teardown (pull_best, pull_all, pull_pinned, none)")

	var upgradeAll bool
	upgrade := &cobra.Command{
		Use:   "upgrade [<name>]",
		Short: "Upgrade one or all persistent remote Worker nodes without interrupting active runs",
		Args:  cobra.MaximumNArgs(1),
		RunE: c.hubAction(func(cmd *cobra.Command, client *transport.HubClient, args []string) (any, error) {
			ctx := cmd.Context()
			if upgradeAll && len(args) > 0 {
				return nil, invalidArg("cannot specify both a node name and --all")
			}
			if !upgradeAll && len(args) == 0 {
				return nil, invalidArg("provide a node name or --all")
			}
			if !upgradeAll {
				return client.ManageNode(ctx, transport.ManageNodeRequest{
					Action: transport.NodeActionUpgrade, Name: args[0],
				})
			}
			nodes, err := client.ListNodes(ctx)
			if err != nil {
				return nil, err
			}
			var batch NodeUpgradeBatchResult
			var failures []error
			for _, node := range nodes {
				if node.Mode != domain.NodeModePersistent || node.Status == domain.NodeStatusRetired {
					continue
				}
				resp, err := client.ManageNode(ctx, transport.ManageNodeRequest{
					Action: transport.NodeActionUpgrade, Name: node.Name,
				})
				if err != nil {
					batch.Failures = append(batch.Failures, NodeUpgradeFailure{Node: node.Name, Error: err.Error()})
					failures = append(failures, fmt.Errorf("upgrade node %s: %w", node.Name, err))
					continue
				}
				batch.Results = append(batch.Results, resp)
			}
			if len(failures) > 0 {
				// hubAction prints no result with an error, so print the outcomes here.
				if err := c.printResult(cmd.OutOrStdout(), batch); err != nil {
					return nil, err
				}
				cmd.SilenceErrors = c.jsonOutput
				return nil, errors.Join(failures...)
			}
			return batch, nil
		}),
	}
	upgrade.Flags().BoolVar(&upgradeAll, "all", false, "Upgrade all active persistent remote Worker nodes")

	var maxGPURuns int
	update := &cobra.Command{
		Use:   "update <name>",
		Short: "Change the settings of a Worker node",
		Args:  cobra.ExactArgs(1),
		RunE: c.action(func(ctx context.Context, client *transport.HubClient, args []string) (any, error) {
			return client.ManageNode(ctx, transport.ManageNodeRequest{
				Action: transport.NodeActionUpdate, Name: args[0], MaxGPURuns: &maxGPURuns,
			})
		}),
	}
	update.Flags().IntVar(&maxGPURuns, "max-gpu-runs", 0, "Maximum concurrent GPU runs on the node (0 removes the limit)")
	_ = update.MarkFlagRequired("max-gpu-runs")

	var req transport.SyncNodeRequest
	sync := &cobra.Command{
		Use:   "sync <exp>",
		Short: "Sync experiment assets to Worker nodes",
		Args:  cobra.ExactArgs(1),
		RunE: c.hubAction(func(cmd *cobra.Command, client *transport.HubClient, args []string) (any, error) {
			req := req
			req.ExperimentName = args[0]
			resp, err := client.SyncNode(cmd.Context(), req)
			if err != nil {
				return nil, err
			}
			for _, node := range resp.Results {
				if !node.OK {
					return c.partialFailure(cmd, resp)
				}
			}
			return resp, nil
		}),
	}
	sync.Flags().StringSliceVar(&req.NodeNames, "nodes", nil, "Comma-separated Worker node names")
	return append(commands, teardown, upgrade, update, sync)
}
