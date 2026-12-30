package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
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
		Args:              cobra.ArbitraryArgs, // route unknown names through runGroup instead of Cobra legacy validation
		SilenceUsage:      true,
		CompletionOptions: cobra.CompletionOptions{DisableDefaultCmd: true},
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(args) != 0 {
				return runGroup(cmd, args)
			}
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
	for _, group := range root.Commands() {
		if group.HasSubCommands() && !group.Runnable() {
			group.RunE = runGroup
		}
	}
	return root
}

func runGroup(cmd *cobra.Command, args []string) error {
	if len(args) == 0 {
		return cmd.Help()
	}
	return fmt.Errorf("%w: unknown command %q for %q", domain.ErrInvalidArgument, args[0], cmd.CommandPath())
}

func invalidArg(format string, args ...any) error {
	err := fmt.Errorf(format, args...)
	if errors.Is(err, domain.ErrInvalidArgument) {
		return err
	}
	return fmt.Errorf("%w: %w", domain.ErrInvalidArgument, err)
}

// Execute owns one-shot error output, including Cobra argument and flag failures.
func Execute(root *cobra.Command, args []string) error {
	root.SetArgs(args)
	root.SilenceErrors = true
	flagError := false
	root.SetFlagErrorFunc(func(_ *cobra.Command, err error) error {
		flagError = true
		return fmt.Errorf("%w: %w", domain.ErrInvalidArgument, err)
	})
	cmd, err := root.ExecuteC()
	if err == nil || cmd != root && cmd.SilenceErrors {
		return err
	}
	// Cobra returns untyped validation errors. Recheck the parsed arguments
	// and flag constraints on failure so runtime errors retain their own codes.
	if !flagError && !errors.Is(err, domain.ErrInvalidArgument) &&
		(cmd.ValidateArgs(cmd.Flags().Args()) != nil || cmd.ValidateRequiredFlags() != nil || cmd.ValidateFlagGroups() != nil) {
		err = fmt.Errorf("%w: %w", domain.ErrInvalidArgument, err)
	}
	asJSON, _ := root.PersistentFlags().GetBool("json")
	// A parse failure can occur before Cobra reaches --json.
	if flagError && !root.PersistentFlags().Changed("json") {
		for _, arg := range args {
			if arg == "--" {
				break
			}
			if arg == "--json" {
				asJSON = true
			} else if value, ok := strings.CutPrefix(arg, "--json="); ok {
				asJSON, _ = strconv.ParseBool(value)
			}
		}
	}
	switch cmd.CommandPath() {
	case "perilea mcp", "perilea shim", "perilea worker dial-stdio", "perilea worker start", "perilea hub start":
		asJSON = false
	case "perilea logs":
		follow, _ := cmd.Flags().GetBool("follow")
		asJSON = asJSON && !follow
	}
	if asJSON {
		response, _ := transport.DescribeError(err)
		_ = json.NewEncoder(cmd.OutOrStdout()).Encode(struct {
			Error   transport.ErrorResponse `json:"error"`
			Command string                  `json:"command"`
		}{response, cmd.CommandPath()})
	} else {
		fmt.Fprintln(cmd.ErrOrStderr(), "Error:", err)
	}
	return err
}
