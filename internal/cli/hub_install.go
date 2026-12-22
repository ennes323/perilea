package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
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
	var r HubInstallResult
	if installHost.goos != "linux" {
		return r, fmt.Errorf("hub install supports Linux with systemd --user only; run `perilea hub start` or `perilea up`")
	}
	if opts.Home == "" {
		return r, fmt.Errorf("Hub home is required")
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
	binary, err := installHost.executable()
	if err != nil {
		return r, fmt.Errorf("find the perilea binary: %w", err)
	}
	if !filepath.IsAbs(binary) {
		return r, fmt.Errorf("perilea binary path %q is not absolute", binary)
	}
	r.Home, r.Binary, r.Unit = home, binary, hubUnitName
	r.Path, r.Warnings = installHubPath(pathEnv)

	systemctl, err := exec.LookPath("systemctl")
	if err != nil {
		return r, fmt.Errorf("systemctl not found on PATH: this host has no systemd; run `perilea up` or `perilea hub start`")
	}
	fragment, err := runInstallCmd(ctx, systemctl, "--user", "show", hubUnitName, "--property=FragmentPath", "--value")
	if err != nil {
		return r, fmt.Errorf("systemd user manager is unreachable (check XDG_RUNTIME_DIR and the user bus): %s", fragment)
	}
	if err := requireLinger(ctx); err != nil {
		return r, err
	}
	r.Linger = true

	unit, err := hubUnit(binary, opts, r.Path)
	if err != nil {
		return r, err
	}
	dir, err := userUnitDir()
	if err != nil {
		return r, err
	}
	r.UnitPath = filepath.Join(dir, hubUnitName)
	if fragment != "" && fragment != r.UnitPath {
		return r, fmt.Errorf("refusing to shadow %s already loaded from %s", hubUnitName, fragment)
	}
	switch existing, err := os.ReadFile(r.UnitPath); {
	case err == nil && string(existing) == unit:
	case err == nil:
		return r, fmt.Errorf("%s exists and differs from the unit to install; compare it, then run `systemctl --user disable --now %s` and remove it to reinstall", r.UnitPath, hubUnitName)
	case errors.Is(err, os.ErrNotExist):
		if err := writeNewFile(r.UnitPath, unit); err != nil {
			return r, err
		}
		r.Changed = true
		if out, err := runInstallCmd(ctx, systemctl, "--user", "daemon-reload"); err != nil {
			return r, fmt.Errorf("systemctl --user daemon-reload: %s", out)
		}
	default:
		return r, err
	}

	r.Enabled = unitState(ctx, systemctl, hubUnitName, "is-enabled") == "enabled"
	r.Active = unitState(ctx, systemctl, hubUnitName, "is-active") == "active"
	if !r.Enabled || !r.Active {
		if out, err := runInstallCmd(ctx, systemctl, "--user", "enable", "--now", hubUnitName); err != nil {
			return r, fmt.Errorf("systemctl --user enable --now %s: %s", hubUnitName, out)
		}
		r.Enabled = unitState(ctx, systemctl, hubUnitName, "is-enabled") == "enabled"
		r.Active = unitState(ctx, systemctl, hubUnitName, "is-active") == "active"
	}
	if !r.Enabled || !r.Active {
		return r, fmt.Errorf("%s is not enabled and active after start (enabled=%t, active=%t); read `journalctl --user -u %s`", hubUnitName, r.Enabled, r.Active, hubUnitName)
	}
	return r, nil
}

func unitState(ctx context.Context, systemctl, unitName, query string) string {
	out, _ := runInstallCmd(ctx, systemctl, "--user", query, unitName)
	return out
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
