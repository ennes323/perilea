package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"

	"github.com/spf13/cobra"
)

const workerUnitName = "perilea-worker.service"

// installHost holds the host facts that tests replace.
var installHost = struct {
	goos       string
	executable func() (string, error)
	runtimeDir string
	userHome   func() (string, error)
}{runtime.GOOS, os.Executable, fmt.Sprintf("/run/user/%d", os.Getuid()), os.UserHomeDir}

type WorkerInstallResult struct {
	Unit     string   `json:"unit"`
	UnitPath string   `json:"unit_path"`
	Root     string   `json:"root"`
	Binary   string   `json:"binary"`
	Path     string   `json:"path"`
	Changed  bool     `json:"changed"`
	Linger   bool     `json:"linger"`
	Enabled  bool     `json:"enabled"`
	Active   bool     `json:"active"`
	Warnings []string `json:"warnings,omitempty"`
}

func workerInstallCommand(defaultRoot string) *cobra.Command {
	var root string
	cmd := &cobra.Command{
		Use:   "install",
		Short: "Install and start the Worker as a systemd --user service (Linux)",
		Long: "Install perilea-worker.service in the systemd user directory with KillMode=process, " +
			"enable it, and start it. The command needs no privileges. It fails before any change " +
			"when user lingering is off, and it refuses to replace an existing unit that differs.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			result, err := installWorker(cmd.Context(), root, os.Getenv("PATH"))
			if err != nil {
				return err
			}
			if asJSON, _ := cmd.Flags().GetBool("json"); asJSON {
				return json.NewEncoder(cmd.OutOrStdout()).Encode(result)
			}
			return writeWorkerInstall(cmd.OutOrStdout(), result)
		},
	}
	cmd.Flags().StringVar(&root, "root", defaultRoot, "Worker root directory")
	return cmd
}

func writeWorkerInstall(out io.Writer, r WorkerInstallResult) error {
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

func installWorker(ctx context.Context, root, pathEnv string) (WorkerInstallResult, error) {
	return installWorkerUnit(ctx, root, pathEnv, true)
}

func installWorkerUnit(ctx context.Context, root, pathEnv string, start bool) (WorkerInstallResult, error) {
	var r WorkerInstallResult
	if installHost.goos != "linux" {
		return r, fmt.Errorf("worker install supports Linux with systemd --user only; run `perilea worker start` in a service manager of this host")
	}
	if root == "" {
		return r, invalidArg("Worker root is required")
	}
	root, err := filepath.Abs(root)
	if err != nil {
		return r, err
	}
	binary, err := installBinary()
	if err != nil {
		return r, err
	}
	r.Root, r.Binary, r.Unit = root, binary, workerUnitName
	r.Path, r.Warnings = installPath(pathEnv)
	rootBin := filepath.Join(root, "bin", "perilea")
	home, homeErr := installHost.userHome()
	userBin := filepath.Join(home, ".local", "bin", "perilea")
	managed := filepath.Clean(binary) == rootBin
	if !managed && homeErr == nil && filepath.Clean(binary) == userBin {
		info, err := os.Lstat(userBin)
		managed = err == nil && info.Mode().IsRegular()
	}
	if !managed {
		r.Warnings = append(r.Warnings, fmt.Sprintf("worker executable %s is outside the paths managed by perilea node upgrade; reinstall from %s or $HOME/.local/bin/perilea", binary, rootBin))
	}

	unit, err := workerUnit(binary, root, r.Path)
	if err != nil {
		return r, err
	}
	if err := validateServiceSocket(filepath.Join(root, "worker.sock")); err != nil {
		return r, err
	}

	svc := systemdService{workerUnitName, "worker", root}
	state, err := svc.install(ctx, binary, unit, upOptions{}, start)
	r.UnitPath, r.Changed, r.Linger = state.UnitPath, state.Changed, state.Linger
	r.Enabled, r.Active = state.Enabled, state.Active
	return r, err
}

func installBinary() (string, error) {
	binary, err := installHost.executable()
	if err != nil {
		return "", fmt.Errorf("find the perilea binary: %w", err)
	}
	if !filepath.IsAbs(binary) {
		return "", fmt.Errorf("perilea binary path %q is not absolute", binary)
	}
	return binary, nil
}

type unitInstallState struct {
	UnitPath                         string
	Changed, Linger, Enabled, Active bool
}

// install returns the progress made even if a later step fails.
func (svc systemdService) install(ctx context.Context, binary, unit string, opts upOptions, start bool) (unitInstallState, error) {
	var r unitInstallState
	systemctl, err := exec.LookPath("systemctl")
	if err != nil {
		if svc.kind == "hub" {
			return r, fmt.Errorf("systemctl not found on PATH: this host has no systemd; run `perilea up` or `perilea hub start`")
		}
		return r, fmt.Errorf("systemctl not found on PATH: this host has no systemd; run `perilea worker start` in another service manager")
	}
	fragment, err := runInstallCmd(ctx, systemctl, "--user", "show", svc.unit, "--property=FragmentPath", "--value")
	if err != nil {
		return r, fmt.Errorf("systemd user manager is unreachable (check XDG_RUNTIME_DIR and the user bus): %w", err)
	}
	if err := requireLinger(ctx); err != nil {
		return r, err
	}
	r.Linger = true

	dir, err := userUnitDir()
	if err != nil {
		return r, err
	}
	r.UnitPath = filepath.Join(dir, svc.unit)
	if fragment != "" && fragment != r.UnitPath {
		return r, fmt.Errorf("refusing to shadow %s already loaded from %s", svc.unit, fragment)
	}
	switch existing, err := os.ReadFile(r.UnitPath); {
	case err == nil && string(existing) == unit:
	case err == nil:
		return r, fmt.Errorf("%s exists and differs from the unit to install; compare it, then run `systemctl --user disable --now %s` and remove it to reinstall", r.UnitPath, svc.unit)
	case errors.Is(err, os.ErrNotExist):
		if err := writeNewFile(r.UnitPath, unit); err != nil {
			return r, err
		}
		r.Changed = true
	default:
		return r, err
	}

	// up stages both files before reloading and verifying the pair.
	if !start {
		return r, nil
	}
	if r.Changed {
		if _, err := runInstallCmd(ctx, systemctl, "--user", "daemon-reload"); err != nil {
			return r, fmt.Errorf("systemctl --user daemon-reload: %w", err)
		}
	}
	if err := svc.verify(ctx, systemctl, dir, binary, opts); err != nil {
		return r, fmt.Errorf("verify %s: %w", svc.unit, err)
	}
	inspectState := func() {
		r.Enabled = unitState(ctx, systemctl, svc.unit, "is-enabled") == "enabled"
		r.Active = unitState(ctx, systemctl, svc.unit, "is-active") == "active"
	}
	inspectState()
	if !r.Enabled || !r.Active {
		if _, err := runInstallCmd(ctx, systemctl, "--user", "enable", "--now", svc.unit); err != nil {
			return r, fmt.Errorf("systemctl --user enable --now %s: %w", svc.unit, err)
		}
		inspectState()
	}
	if !r.Enabled || !r.Active {
		return r, fmt.Errorf("%s is not enabled and active after start (enabled=%t, active=%t); read `journalctl --user -u %s`", svc.unit, r.Enabled, r.Active, svc.unit)
	}
	return r, nil
}

func unitState(ctx context.Context, systemctl, unitName, query string) string {
	out, err := runInstallCmd(ctx, systemctl, "--user", query, unitName)
	if err != nil {
		return ""
	}
	return out
}

// requireLinger fails when systemd would stop the user's services at logout.
func requireLinger(ctx context.Context) error {
	u, err := user.Current()
	if err != nil {
		return err
	}
	loginctl, err := exec.LookPath("loginctl")
	if err != nil {
		return fmt.Errorf("loginctl not found: cannot verify user lingering; the Worker stops at logout unless `sudo loginctl enable-linger %s` was run", u.Username)
	}
	out, err := runInstallCmd(ctx, loginctl, "show-user", u.Uid, "--property=Linger", "--value")
	if err != nil {
		return fmt.Errorf("cannot verify user lingering (loginctl show-user: %w); run `sudo loginctl enable-linger %s` and retry", err, u.Username)
	}
	if out != "yes" {
		return fmt.Errorf("user lingering is off, so systemd stops the Worker at logout; run `sudo loginctl enable-linger %s` and retry (nothing was installed)", u.Username)
	}
	return nil
}

func userUnitDir() (string, error) {
	if dir := os.Getenv("XDG_CONFIG_HOME"); filepath.IsAbs(dir) {
		return filepath.Join(dir, "systemd", "user"), nil
	}
	home, err := installHost.userHome()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".config", "systemd", "user"), nil
}

// writeNewFile creates path and fails when it appeared since the last check.
func writeNewFile(path, content string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".perilea-worker-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, werr := tmp.WriteString(content)
	cerr := tmp.Close()
	if werr != nil || cerr != nil {
		return errors.Join(werr, cerr)
	}
	if err := os.Chmod(tmp.Name(), 0o644); err != nil {
		return err
	}
	if err := os.Link(tmp.Name(), path); err != nil {
		return fmt.Errorf("create %s: %w", path, err)
	}
	return nil
}

func runInstallCmd(ctx context.Context, name string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	if installHost.goos == "linux" && !filepath.IsAbs(os.Getenv("XDG_RUNTIME_DIR")) {
		runtimeDir := ""
		dir := installHost.runtimeDir
		if fi, err := os.Lstat(dir); err == nil && fi.Mode() == os.ModeDir|0700 {
			if st, ok := fi.Sys().(*syscall.Stat_t); ok && int(st.Uid) == os.Getuid() {
				runtimeDir = dir
			}
		}
		cmd.Env = append(os.Environ(), "XDG_RUNTIME_DIR="+runtimeDir)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdout, err := cmd.Output()
	if detail := strings.TrimSpace(stderr.String()); err != nil && detail != "" {
		err = fmt.Errorf("%w: %s", err, detail)
	}
	return strings.TrimSpace(string(stdout)), err
}

// installPath keeps the absolute entries of the install-time PATH so the unit finds uv as the shell does.
// If uv is missing from PATH but present in $HOME/.local/bin, it appends $HOME/.local/bin automatically.
func installPath(pathEnv string) (string, []string) {
	var dirs []string
	seen := map[string]bool{}
	uv := false
	for _, dir := range filepath.SplitList(pathEnv) {
		if !filepath.IsAbs(dir) || seen[dir] {
			continue
		}
		seen[dir] = true
		dirs = append(dirs, dir)
		if info, err := os.Stat(filepath.Join(dir, "uv")); err == nil && !info.IsDir() {
			uv = true
		}
	}
	if !uv {
		if home, err := installHost.userHome(); err == nil && filepath.IsAbs(home) {
			localBin := filepath.Join(home, ".local", "bin")
			if info, err := os.Stat(filepath.Join(localBin, "uv")); err == nil && !info.IsDir() {
				if !seen[localBin] {
					seen[localBin] = true
					dirs = append(dirs, localBin)
				}
				uv = true
			}
		}
	}
	if len(dirs) == 0 {
		dirs = []string{"/usr/local/bin", "/usr/bin", "/bin"}
	}
	var warnings []string
	if !uv {
		warnings = append(warnings, "uv is not on PATH; environment preparation fails until PATH has uv and the unit is reinstalled")
	}
	return strings.Join(dirs, ":"), warnings
}

func workerUnit(binary, root, path string) (string, error) {
	bin, err := systemdQuote(binary, true)
	if err != nil {
		return "", err
	}
	rootArg, err := systemdQuote(root, true)
	if err != nil {
		return "", err
	}
	env, err := systemdQuote("PATH="+path, false)
	if err != nil {
		return "", err
	}
	return "[Unit]\nDescription=Perilea Worker\n\n" +
		"[Service]\nType=simple\n" +
		"ExecStart=" + bin + " worker start --root " + rootArg + "\n" +
		"Environment=" + env + "\n" +
		"Restart=on-failure\nRestartSec=5\n" +
		// Restart or stop must end only the Worker. The run shims keep the training processes alive.
		"KillMode=process\n\n" +
		"[Install]\nWantedBy=default.target\n", nil
}

// systemdQuote quotes one unit-file word. ExecStart= also expands $, so it needs expand set.
func systemdQuote(s string, expand bool) (string, error) {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range s {
		switch {
		case r < 0x20 || r == 0x7f:
			return "", fmt.Errorf("%q has a control character that a unit file cannot hold", s)
		case r == '"' || r == '\\':
			b.WriteByte('\\')
			b.WriteRune(r)
		case r == '%':
			b.WriteString("%%")
		case r == '$' && expand:
			b.WriteString("$$")
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
	return b.String(), nil
}
