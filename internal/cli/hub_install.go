package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/cobra"
)

const hubUnitName = "perilea-hub.service"

type HubInstallOptions struct {
	Home              string
	DistDir           string
	PollInterval      time.Duration
	DisconnectTimeout time.Duration
}

type HubInstallResult struct {
	Unit     string   `json:"unit"`
	UnitPath string   `json:"unit_path"`
	Home     string   `json:"home"`
	Binary   string   `json:"binary"`
	Path     string   `json:"path"`
	Changed  bool     `json:"changed"`
	Linger   bool     `json:"linger"`
	Enabled  bool     `json:"enabled"`
	Active   bool     `json:"active"`
	Warnings []string `json:"warnings,omitempty"`
}

func hubInstallCommand(hubHome *string) *cobra.Command {
	var opts HubInstallOptions
	cmd := &cobra.Command{
		Use:   "install",
		Short: "Install and start the Hub as a systemd --user service (Linux)",
		Long: "Install perilea-hub.service in the systemd user directory with KillMode=process, " +
			"enable it, and start it. The command needs no privileges. It fails before any change " +
			"when user lingering is off, and it refuses to replace an existing unit that differs.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			installOpts := opts
			if !cmd.Flags().Changed("home") {
				installOpts.Home = *hubHome
			}
			result, err := installHub(cmd.Context(), installOpts, os.Getenv("PATH"))
			if err != nil {
				return err
			}
			if asJSON, _ := cmd.Flags().GetBool("json"); asJSON {
				return json.NewEncoder(cmd.OutOrStdout()).Encode(result)
			}
			return writeHubInstall(cmd.OutOrStdout(), result)
		},
	}
	cmd.Flags().StringVar(&opts.Home, "home", *hubHome, "Hub home directory")
	cmd.Flags().StringVar(&opts.DistDir, "dist-dir", os.Getenv("PERILEA_DIST_DIR"), "Directory containing dist binaries perilea-<os>-<arch>")
	cmd.Flags().DurationVar(&opts.PollInterval, "poll-interval", 15*time.Second, "Worker polling interval")
	cmd.Flags().DurationVar(&opts.DisconnectTimeout, "disconnect-timeout", time.Minute, "Worker disconnect timeout")
	return cmd
}

func writeHubInstall(out io.Writer, r HubInstallResult) error {
	state := "unchanged"
	if r.Changed {
		state = "installed"
	}
	if _, err := fmt.Fprintf(out, "%s\t%s\t%s\n", r.Unit, state, r.UnitPath); err != nil {
		return err
	}
	for _, w := range r.Warnings {
		if _, err := fmt.Fprintf(out, "warning: %s\n", w); err != nil {
			return err
		}
	}
	return nil
}

func installHub(ctx context.Context, opts HubInstallOptions, pathEnv string) (HubInstallResult, error) {
	return installHubUnit(ctx, opts, pathEnv, true)
}

func installHubUnit(ctx context.Context, opts HubInstallOptions, pathEnv string, start bool) (HubInstallResult, error) {
	var r HubInstallResult
	if installHost.goos != "linux" {
		return r, fmt.Errorf("hub install supports Linux with systemd --user only; run `perilea hub start` or `perilea up`")
	}
	if opts.Home == "" {
		return r, invalidArg("Hub home is required")
	}
	home, err := filepath.Abs(opts.Home)
	if err != nil {
		return r, err
	}
	opts.Home = home
	if opts.DistDir != "" {
		opts.DistDir, err = filepath.Abs(opts.DistDir)
		if err != nil {
			return r, err
		}
	}
	binary, err := installBinary()
	if err != nil {
		return r, err
	}
	r.Home, r.Binary, r.Unit = home, binary, hubUnitName
	r.Path, r.Warnings = installHubPath(pathEnv)

	unit, err := hubUnit(binary, opts, r.Path)
	if err != nil {
		return r, err
	}
	if err := validateServiceSocket(filepath.Join(home, "hub.sock")); err != nil {
		return r, err
	}

	svc := systemdService{hubUnitName, "hub", home}
	state, err := svc.install(ctx, binary, unit, upOptions{DistExplicit: true, DistDir: opts.DistDir}, start)
	r.UnitPath, r.Changed, r.Linger = state.UnitPath, state.Changed, state.Linger
	r.Enabled, r.Active = state.Enabled, state.Active
	return r, err
}

func installHubPath(pathEnv string) (string, []string) {
	var dirs []string
	seen := map[string]bool{}
	hasGit := false
	for _, dir := range filepath.SplitList(pathEnv) {
		if !filepath.IsAbs(dir) || seen[dir] {
			continue
		}
		seen[dir] = true
		dirs = append(dirs, dir)
		if info, err := os.Stat(filepath.Join(dir, "git")); err == nil && !info.IsDir() {
			hasGit = true
		}
	}
	if len(dirs) == 0 {
		dirs = []string{"/usr/local/bin", "/usr/bin", "/bin"}
	}
	var warnings []string
	if !hasGit {
		warnings = append(warnings, "git is not on PATH; code snapshots require git 2.34+ on PATH")
	}
	return strings.Join(dirs, ":"), warnings
}

func hubUnit(binary string, opts HubInstallOptions, path string) (string, error) {
	bin, err := systemdQuote(binary, true)
	if err != nil {
		return "", err
	}
	homeArg, err := systemdQuote(opts.Home, true)
	if err != nil {
		return "", err
	}
	execLine := bin + " hub start --home " + homeArg
	if opts.DistDir != "" {
		distArg, err := systemdQuote(opts.DistDir, true)
		if err != nil {
			return "", err
		}
		execLine += " --dist-dir " + distArg
	}
	if opts.PollInterval > 0 && opts.PollInterval != 15*time.Second {
		execLine += " --poll-interval " + opts.PollInterval.String()
	}
	if opts.DisconnectTimeout > 0 && opts.DisconnectTimeout != time.Minute {
		execLine += " --disconnect-timeout " + opts.DisconnectTimeout.String()
	}
	env, err := systemdQuote("PATH="+path, false)
	if err != nil {
		return "", err
	}
	return "[Unit]\nDescription=Perilea Hub\nAfter=network-online.target " + workerUnitName + "\n\n" +
		"[Service]\nType=simple\n" +
		"ExecStart=" + execLine + "\n" +
		"Environment=" + env + "\n" +
		"Restart=on-failure\nRestartSec=5\n" +
		"KillMode=process\n\n" +
		"[Install]\nWantedBy=default.target\n", nil
}
