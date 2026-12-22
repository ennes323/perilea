package cli

import (
	"encoding/json"
	"fmt"

	"github.com/spf13/cobra"
)

func NewRootCmd(version string) *cobra.Command {
	return NewRootCmdWithRuntime(version, Runtime{})
}

func NewRootCmdWithRuntime(version string, rt Runtime) *cobra.Command {
	var client hubCLI
	var showVersion bool
	printVersion := func(cmd *cobra.Command, _ []string) error {
		if client.jsonOutput {
			return json.NewEncoder(cmd.OutOrStdout()).Encode(map[string]string{"version": version})
		}
		_, err := fmt.Fprintln(cmd.OutOrStdout(), version)
		return err
	}
	root := &cobra.Command{
		Use:               "perilea",
		Short:             "Manage research experiments and runs",
		SilenceUsage:      true,
		CompletionOptions: cobra.CompletionOptions{DisableDefaultCmd: true},
		RunE: func(cmd *cobra.Command, args []string) error {
			if showVersion {
				return printVersion(cmd, args)
			}
			return cmd.Help()
		},
	}
	root.Flags().BoolVar(&showVersion, "version", false, "Print the Perilea version")
	root.PersistentFlags().BoolVar(&client.jsonOutput, "json", false, "Print JSON output")
	root.PersistentFlags().StringVar(&client.home, "hub-home", defaultHome("hub"), "Hub home directory")
	root.AddCommand(&cobra.Command{
		Use:   "version",
		Short: "Print the Perilea version",
		Args:  cobra.NoArgs,
		RunE:  printVersion,
	})
	root.AddCommand(hubCommand(version, &client.home, rt.RunHub), workerCommand(rt.RunWorker), shimCommand(rt.RunShim))
	root.AddCommand(mcpCommand(version, &client.home, rt.RunMCP))
	root.AddCommand(skillCommand(rt.SkillFS), upCommand(&client.home), downCommand(&client.home))
	root.AddCommand(client.commands()...)
	return root
}
