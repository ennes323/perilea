package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

type UpResult struct {
	Mode           string                      `json:"mode"` // systemd | detached
	HubHome        string                      `json:"hub_home"`
	WorkRoot       string                      `json:"work_root"`
	NodeName       string                      `json:"node_name,omitempty"`
	NodeRegistered bool                        `json:"node_registered,omitempty"`
	Restarted      bool                        `json:"restarted,omitempty"`
	HubPID         int                         `json:"hub_pid,omitempty"`
	WorkerPID      int                         `json:"worker_pid,omitempty"`
	Health         transport.HubHealthResponse `json:"health"`
	Status         domain.StatusSummary        `json:"status"`
	Warnings       []string                    `json:"warnings,omitempty"`
}

type DownResult struct {
	Warnings      []string `json:"warnings,omitempty"`
	Mode          string   `json:"mode"` // systemd | detached
	HubStopped    bool     `json:"hub_stopped"`
	WorkerStopped bool     `json:"worker_stopped"`
}

func upCommand(hubHome *string) *cobra.Command {
	var workRoot, nodeName, distDir string
	var restart bool
	var waitTimeout time.Duration
	cmd := &cobra.Command{
		Use:   "up",
		Short: "Start or restart the Hub and local Worker and register the local node",
		Long: "Start the local Worker and Hub using systemd --user when available (Linux with lingering), " +
			"or as detached setsid daemons when no local Perilea units exist, then verify health and " +
			"ensure the local node is registered.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			res, err := runUp(ctx, upOptions{
				HubHome:  *hubHome,
				WorkRoot: workRoot,
				NodeName: nodeName,
				DistDir:  distDir, DistExplicit: cmd.Flags().Changed("dist-dir"),
				Restart:     restart,
				WaitTimeout: waitTimeout,
			})
			if err != nil {
				if restart {
					return fmt.Errorf("restart failed (previous daemons may have stopped): %w", err)
				}
				return err
			}
			if asJSON, _ := cmd.Flags().GetBool("json"); asJSON {
				return json.NewEncoder(cmd.OutOrStdout()).Encode(res)
			}
			return writeUpResult(cmd.OutOrStdout(), res)
		},
	}
	cmd.Flags().StringVar(&workRoot, "work-root", defaultHome("worker"), "Local Worker root directory")
	cmd.Flags().StringVar(&nodeName, "node-name", "", "Local Worker node name (defaults to short hostname)")
	cmd.Flags().StringVar(&distDir, "dist-dir", os.Getenv("PERILEA_DIST_DIR"), "Directory containing dist binaries perilea-<os>-<arch>")
	cmd.Flags().BoolVar(&restart, "restart", false, "Restart running Hub and Worker daemons without interrupting active runs")
	cmd.Flags().DurationVar(&waitTimeout, "wait-timeout", 15*time.Second, "Maximum time to wait for Hub health")
	return cmd
}

func downCommand(hubHome *string) *cobra.Command {
	var workRoot string
	cmd := &cobra.Command{
		Use:   "down",
		Short: "Stop the Hub and local Worker without interrupting active runs",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			res, err := runDown(cmd.Context(), *hubHome, workRoot)
			if err != nil {
				return err
			}
			if asJSON, _ := cmd.Flags().GetBool("json"); asJSON {
				return json.NewEncoder(cmd.OutOrStdout()).Encode(res)
			}
			return writeDownResult(cmd.OutOrStdout(), res)
		},
	}
	cmd.Flags().StringVar(&workRoot, "work-root", defaultHome("worker"), "Local Worker root directory")
	return cmd
}

func writeUpResult(out io.Writer, r UpResult) error {
	if _, err := fmt.Fprintf(out, "%s\t%s\t%s\t%s\n", r.Mode, r.Health.Status, r.Health.Version, r.HubHome); err != nil {
		return err
	}
	for _, n := range r.Status.Nodes {
		if _, err := fmt.Fprintf(out, "node\t%s\t%s\t%s\n", n.Name, n.Mode, n.Status); err != nil {
			return err
		}
	}
	for _, w := range r.Warnings {
		if _, err := fmt.Fprintf(out, "warning: %s\n", w); err != nil {
			return err
		}
	}
	return nil
}

func writeDownResult(out io.Writer, r DownResult) error {
	for _, warning := range r.Warnings {
		if _, err := fmt.Fprintln(out, "warning:", warning); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintf(out, "%s\thub_stopped=%t\tworker_stopped=%t\n", r.Mode, r.HubStopped, r.WorkerStopped)
	return err
}

type upOptions struct {
	HubHome      string
	WorkRoot     string
	NodeName     string
	DistDir      string
	DistExplicit bool
	Restart      bool
	WaitTimeout  time.Duration
}

func runUp(ctx context.Context, opts upOptions) (UpResult, error) {
	if opts.HubHome == "" {
		return UpResult{}, invalidArg("Hub home is required")
	}
	if opts.WorkRoot == "" {
		return UpResult{}, invalidArg("Worker root is required")
	}
	hubHome, err := filepath.Abs(opts.HubHome)
	if err != nil {
		return UpResult{}, err
	}
	workRoot, err := filepath.Abs(opts.WorkRoot)
	if err != nil {
		return UpResult{}, err
	}
	for _, socket := range []string{filepath.Join(hubHome, "hub.sock"), transport.WorkerSocketPath(workRoot)} {
		if err := validateServiceSocket(socket); err != nil {
			return UpResult{}, err
		}
	}
	if opts.WaitTimeout <= 0 {
		opts.WaitTimeout = 15 * time.Second
	}
	res := UpResult{HubHome: hubHome, WorkRoot: workRoot, Restarted: opts.Restart}

	var children detachedChildren
	systemctl, err := canUseSystemdUser(ctx)
	if err != nil {
		return UpResult{}, err
	}
	if systemctl != "" {
		res.Mode = "systemd"
		if err := ensureSystemdServices(ctx, systemctl, opts, &res); err != nil {
			return UpResult{}, err
		}
	} else {
		res.Mode = "detached"
		binary, err := installHost.executable()
		if err != nil {
			return UpResult{}, fmt.Errorf("find perilea binary: %w", err)
		}
		defer children.rollback()
		workerPID, hubPID, err := children.ensureDetachedServices(ctx, binary, hubHome, workRoot, opts.DistDir, opts.Restart)
		if err != nil {
			return UpResult{}, err
		}
		res.WorkerPID = workerPID
		res.HubPID = hubPID
	}

	client := transport.NewHubClient(filepath.Join(hubHome, "hub.sock"))
	health, err := waitHubHealth(ctx, client, opts.WaitTimeout, &children)
	if err != nil {
		return UpResult{}, err
	}
	if health.Status != "ok" || filepath.IsAbs(health.HubHome) && canonicalPath("", health.HubHome) != canonicalPath("", hubHome) {
		return UpResult{}, fmt.Errorf("unexpected Hub health for %s: %q at %q", hubHome, health.Status, health.HubHome)
	}
	res.Health = health

	nodes, err := client.ListNodes(ctx)
	if err != nil {
		return UpResult{}, fmt.Errorf("list nodes: %w", err)
	}
	var existing *domain.Node
	selectedRoot := canonicalPath("", workRoot)
	for i := range nodes {
		n := &nodes[i]
		if n.Mode == domain.NodeModeLocal && n.Status != domain.NodeStatusRetired {
			nRoot, err := filepath.Abs(n.WorkRoot)
			if err == nil && n.WorkRoot != "" && canonicalPath("", nRoot) == selectedRoot {
				existing = n
				break
			}
		}
	}
	if existing != nil {
		res.NodeName = existing.Name
	} else {
		name := strings.TrimSpace(opts.NodeName)
		if name == "" {
			name = defaultLocalNodeName()
		}
		node, err := client.RegisterNode(ctx, transport.RegisterNodeRequest{
			Name: name, Mode: domain.NodeModeLocal, WorkRoot: workRoot,
		})
		if err != nil {
			return UpResult{}, fmt.Errorf("register local node %q: %w", name, err)
		}
		res.NodeName = node.Name
		res.NodeRegistered = true
	}

	status, err := client.GetStatus(ctx, transport.StatusRequest{})
	if err != nil {
		return UpResult{}, fmt.Errorf("get hub status: %w", err)
	}
	if err := children.commit(hubHome, workRoot); err != nil {
		return UpResult{}, err
	}
	res.Status = status
	return res, nil
}

func runDown(ctx context.Context, hubHome, workRoot string) (DownResult, error) {
	if hubHome == "" {
		return DownResult{}, invalidArg("Hub home is required")
	}
	if workRoot == "" {
		return DownResult{}, invalidArg("Worker root is required")
	}
	absHub, err := filepath.Abs(hubHome)
	if err != nil {
		return DownResult{}, err
	}
	absWorker, err := filepath.Abs(workRoot)
	if err != nil {
		return DownResult{}, err
	}

	res := DownResult{Mode: "detached"}
	systemctl, err := canUseSystemdUser(ctx)
	if err != nil {
		return res, err
	}
	for _, svc := range []struct {
		unit, kind, dir string
		stopped         *bool
		stop            func(context.Context, string) (bool, error)
	}{
		{hubUnitName, "hub", absHub, &res.HubStopped, stopDetachedHub},
		{workerUnitName, "worker", absWorker, &res.WorkerStopped, stopDetachedWorker},
	} {
		managed := false
		if systemctl != "" {
			state, err := runInstallCmd(ctx, systemctl, "--user", "is-active", svc.unit)
			switch state {
			case "activating", "deactivating", "reloading":
				// is-active can exit nonzero while a job is in progress.
				managed = true
			case "inactive", "failed", "unknown":
			// Look for a detached listener below.
			default:
				if err != nil {
					return res, fmt.Errorf("cannot verify systemctl --user is-active %s (state %q): %w", svc.unit, state, err)
				}
				if state != "active" {
					return res, fmt.Errorf("cannot verify systemctl --user is-active %s: %s", svc.unit, state)
				}
				managed = true
			}
		}
		if managed {
			out, err := runInstallCmd(ctx, systemctl, "--user", "show", svc.unit, "--property=ExecStart", "--value")
			configured := ""
			if err == nil {
				configured = unitDirectory(ctx, systemctl, svc.unit, svc.kind, out)
			}
			if configured != "" && canonicalPath("", configured) == canonicalPath("", svc.dir) {
				if err := requireProcessMode(ctx, systemctl, svc.unit); err != nil {
					return res, err
				}
				if _, err := runInstallCmd(ctx, systemctl, "--user", "stop", svc.unit); err != nil {
					return res, fmt.Errorf("stop %s: %w", svc.unit, err)
				}
				res.Mode = "systemd"
				*svc.stopped = true
				continue
			}
			if configured == "" {
				// A listener here could be the unit itself. Do not signal it indirectly.
				res.Warnings = append(res.Warnings, fmt.Sprintf("left %s running (unverified ExecStart); selected %s. Check systemctl --user show %s --property=ExecStart", svc.unit, svc.dir, svc.unit))
				continue
			}
			res.Warnings = append(res.Warnings, fmt.Sprintf("left %s running (%s); selected %s. Check systemctl --user show %s --property=ExecStart", svc.unit, configured, svc.dir, svc.unit))
		}
		*svc.stopped, err = svc.stop(ctx, svc.dir)
		if err != nil {
			return res, err
		}
	}
	return res, nil
}

// Prefer effective settings. A fragment can recover lost argument boundaries
// only if there are no overrides and its command agrees with the loaded unit.
func unitDirectory(ctx context.Context, systemctl, unit, kind, out string) string {
	return serviceDirectory(unitCommand(ctx, systemctl, unit, kind, out), kind)
}

func unitCommand(ctx context.Context, systemctl, unit, kind, out string) []string {
	if strings.ContainsAny(out, "\r\n") {
		return nil
	}
	if strings.HasPrefix(out, "{") {
		if !strings.HasSuffix(out, "}") || strings.Count(out, "argv[]=") != 1 || strings.Count(out, "{") != 1 || strings.Count(out, "}") != 1 {
			return nil
		}
		prefix, rest, _ := strings.Cut(out, "argv[]=")
		if !strings.HasPrefix(prefix, "{ path=") || !strings.HasSuffix(strings.TrimSpace(prefix), ";") {
			return nil
		}
		var ok bool
		out, _, ok = strings.Cut(rest, " ;")
		if !ok {
			return nil
		}
	}
	if args := flattenedArgs(out); serviceDirectory(args, kind) != "" {
		return args
	}
	if out == "" || strings.Contains(out, ";") {
		return nil
	}
	drops, err := runInstallCmd(ctx, systemctl, "--user", "show", unit, "--property=DropInPaths", "--value")
	if err != nil || drops != "" {
		return nil
	}
	path, err := runInstallCmd(ctx, systemctl, "--user", "show", unit, "--property=FragmentPath", "--value")
	if err != nil || !filepath.IsAbs(path) {
		return nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var args []string
	for _, line := range strings.Split(string(data), "\n") {
		key, value, ok := strings.Cut(line, "=")
		if !ok || strings.TrimSpace(key) != "ExecStart" {
			continue
		}
		if args != nil {
			return nil
		}
		args = unitArgs(value)
		if len(args) == 0 {
			return nil
		}
		for i, arg := range args {
			args[i] = strings.NewReplacer("%%", "%", "$$", "$").Replace(arg)
		}
	}
	if strings.Join(args, " ") != out {
		return nil
	}
	return args
}

// Both ps and systemctl can flatten argv. Keep the whole path through
// the next option, so "/my root 2" cannot match "/my root".
func flattenedArgs(line string) []string {
	var args []string
	if strings.ContainsAny(line, "\"'\\;") {
		args = unitArgs(line)
	} else {
		// Retain repeated spaces inside unquoted path values.
		args = strings.Split(strings.TrimSuffix(line, "\n"), " ")
	}
	for i := 1; i < len(args); i++ {
		flag, _, inline := strings.Cut(args[i], "=")
		switch flag {
		case "--home", "--hub-home", "--root", "--dist-dir":
		default:
			continue
		}
		if !inline {
			i++
		}
		if i >= len(args) {
			return nil
		}
		end := i + 1
		for end < len(args) && !strings.HasPrefix(args[end], "-") {
			if end+1 < len(args) && args[end] == "hub" && args[end+1] == "start" {
				break
			}
			end++
		}
		args[i] = strings.Join(args[i:end], " ")
		args = append(args[:i+1], args[end:]...)
	}
	return args
}

func unitArgs(out string) []string {
	var args []string
	for out = strings.TrimSpace(out); out != ""; out = strings.TrimSpace(out) {
		var word strings.Builder
		for len(out) > 0 && out[0] != ' ' && out[0] != '\t' {
			switch out[0] {
			case '"':
				q, err := strconv.QuotedPrefix(out)
				if err != nil {
					return nil
				}
				value, err := strconv.Unquote(q)
				if err != nil {
					return nil
				}
				word.WriteString(value)
				out = out[len(q):]
			case '\'':
				value, rest, ok := strings.Cut(out[1:], "'")
				if !ok {
					return nil
				}
				word.WriteString(value)
				out = rest
			case '\\', ';', '\n':
				return nil
			default:
				word.WriteByte(out[0])
				out = out[1:]
			}
		}
		args = append(args, word.String())
	}
	return args
}

// Use the CLI's own flag parsing and precedence without executing the command.
func serviceDirectory(args []string, kind string) string {
	_, dir := parseService(args, kind)
	if !filepath.IsAbs(dir) {
		return ""
	}
	return dir
}

func parseService(args []string, kind string) (*cobra.Command, string) {
	if len(args) < 3 || args[0] == "" {
		return nil, ""
	}
	seenDir := false
	for _, arg := range args[1:] {
		name, _, _ := strings.Cut(arg, "=")
		if name == "--home" || name == "--hub-home" || name == "--root" {
			if seenDir {
				return nil, ""
			}
			seenDir = true
		}
	}
	root := NewRootCmd("")
	root.SetOut(io.Discard) // Inspecting an existing daemon must not emit flag deprecation warnings.
	cmd, flags, err := root.Find(args[1:])
	if err != nil || cmd.CommandPath() != "perilea "+kind+" start" || cmd.ParseFlags(flags) != nil || cmd.Flags().NArg() != 0 {
		return nil, ""
	}
	flag := "root"
	if kind == "hub" {
		flag = "home"
		if !cmd.Flags().Changed(flag) {
			flag = "hub-home"
		}
	}
	if !cmd.Flags().Changed(flag) {
		return cmd, ""
	}
	dir, err := cmd.Flags().GetString(flag)
	if err != nil {
		return nil, ""
	}
	return cmd, dir
}

func canUseSystemdUser(ctx context.Context) (string, error) {
	if installHost.goos != "linux" {
		return "", nil
	}
	ctl, err := exec.LookPath("systemctl")
	if err == nil {
		_, err = runInstallCmd(ctx, ctl, "--user", "show-environment")
	}
	if err == nil {
		if err = requireLinger(ctx); err == nil {
			return ctl, nil
		}
	}
	dir, e := userUnitDir()
	if e != nil {
		return "", fmt.Errorf("cannot check for installed systemd user units: %w", e)
	}
	for _, path := range []string{filepath.Join(dir, workerUnitName), filepath.Join(dir, hubUnitName)} {
		if _, e := os.Lstat(path); !errors.Is(e, os.ErrNotExist) {
			return "", fmt.Errorf("cannot use systemctl --user with %s present; check XDG_RUNTIME_DIR, user bus and lingering: %w", path, err)
		}
	}
	return "", ctx.Err()
}

func requireProcessMode(ctx context.Context, ctl, unit string) error {
	mode, err := runInstallCmd(ctx, ctl, "--user", "show", "--property=KillMode", "--value", unit)
	if err != nil {
		return fmt.Errorf("refusing %s: cannot verify effective KillMode=process: %w", unit, err)
	}
	if mode != "process" {
		return fmt.Errorf("refusing %s: expected effective KillMode=process, got %q (check systemctl --user show and drop-ins)", unit, mode)
	}
	return nil
}

type systemdService struct {
	unit, kind, dir string
}

var errUnitMissing = errors.New("systemd unit missing")

// A daemon-reload (including one triggered by installing the other service)
// invalidates every previously observed fragment and effective command.
func (svc systemdService) verify(ctx context.Context, ctl, dir, binary string, opts upOptions) error {
	path := filepath.Join(dir, svc.unit)
	fragment, err := runInstallCmd(ctx, ctl, "--user", "show", svc.unit, "--property=FragmentPath", "--value")
	if err != nil {
		return fmt.Errorf("inspect %s: %w", svc.unit, err)
	}
	_, err = os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) && fragment == "" {
		return errUnitMissing
	}
	if err != nil || fragment != path {
		return fmt.Errorf("expected %s loaded from %s, got %q", svc.unit, path, fragment)
	}
	out, err := runInstallCmd(ctx, ctl, "--user", "show", svc.unit, "--property=ExecStart", "--value")
	if err != nil {
		return fmt.Errorf("inspect %s ExecStart: %w", svc.unit, err)
	}
	args := unitCommand(ctx, ctl, svc.unit, svc.kind, out)
	cmd, configured := parseService(args, svc.kind)
	wrongPath := strings.HasPrefix(out, "{") && !strings.HasPrefix(out, "{ path="+binary+" ;")
	if cmd == nil || wrongPath || args[0] != binary || !filepath.IsAbs(configured) ||
		canonicalPath("", configured) != canonicalPath("", svc.dir) {
		return fmt.Errorf("cannot verify %s ExecStart for binary %s and directory %s", svc.unit, binary, svc.dir)
	}
	if svc.kind == "hub" {
		if fg, err := cmd.Flags().GetBool("foreground"); err == nil && !fg {
			return fmt.Errorf("%s ExecStart sets --foreground=false, which hub start rejects; remove the flag before restarting", svc.unit)
		}
	}
	if svc.kind == "hub" && opts.DistExplicit {
		dist := ""
		if cmd.Flags().Changed("dist-dir") {
			dist, _ = cmd.Flags().GetString("dist-dir")
		}
		want := opts.DistDir
		if want != "" {
			want, err = filepath.Abs(want)
			if err != nil {
				return err
			}
		}
		if dist != want && (dist == "" || want == "" || !filepath.IsAbs(dist) || canonicalPath("", dist) != canonicalPath("", want)) {
			return fmt.Errorf("installed --dist-dir %q conflicts with requested %q", dist, want)
		}
	}
	return requireProcessMode(ctx, ctl, svc.unit)
}

func ensureSystemdServices(ctx context.Context, ctl string, opts upOptions, res *UpResult) error {
	dir, err := userUnitDir()
	if err != nil {
		return err
	}
	binary, err := installHost.executable()
	if err != nil {
		return err
	}
	services := []systemdService{{workerUnitName, "worker", res.WorkRoot}, {hubUnitName, "hub", res.HubHome}}
	var missing []systemdService
	for _, svc := range services {
		err := svc.verify(ctx, ctl, dir, binary, opts)
		if errors.Is(err, errUnitMissing) {
			missing = append(missing, svc)
		} else if err != nil {
			return err
		}
	}
	for _, svc := range missing {
		if svc.kind == "worker" {
			r, err := installWorkerUnit(ctx, res.WorkRoot, os.Getenv("PATH"), false)
			if err != nil {
				return err
			}
			res.Warnings = append(res.Warnings, r.Warnings...)
		} else {
			r, err := installHubUnit(ctx, HubInstallOptions{Home: res.HubHome, DistDir: opts.DistDir}, os.Getenv("PATH"), false)
			if err != nil {
				return err
			}
			res.Warnings = append(res.Warnings, r.Warnings...)
		}
	}
	// enable --now can reload unit files. Refresh and check the whole pair
	// before enabling either, even when both fragments already existed.
	var enable []systemdService
	for _, svc := range services {
		if unitState(ctx, ctl, svc.unit, "is-enabled") != "enabled" || unitState(ctx, ctl, svc.unit, "is-active") != "active" {
			enable = append(enable, svc)
		}
	}
	if len(missing) > 0 || len(enable) > 0 {
		if _, err := runInstallCmd(ctx, ctl, "--user", "daemon-reload"); err != nil {
			return fmt.Errorf("systemctl --user daemon-reload: %w", err)
		}
		for _, svc := range services {
			if err := svc.verify(ctx, ctl, dir, binary, opts); err != nil {
				return fmt.Errorf("after reload %s: %w", svc.unit, err)
			}
		}
	}
	for _, svc := range enable {
		if _, err := runInstallCmd(ctx, ctl, "--user", "enable", "--now", svc.unit); err != nil {
			return fmt.Errorf("enable %s: %w", svc.unit, err)
		}
		if unitState(ctx, ctl, svc.unit, "is-enabled") != "enabled" {
			return fmt.Errorf("%s is not enabled after startup", svc.unit)
		}
	}
	if opts.Restart {
		for _, svc := range services {
			if err := svc.verify(ctx, ctl, dir, binary, opts); err != nil {
				return fmt.Errorf("before restart %s: %w", svc.unit, err)
			}
			if _, err := runInstallCmd(ctx, ctl, "--user", "restart", svc.unit); err != nil {
				return fmt.Errorf("restart %s: %w", svc.unit, err)
			}
		}
	}
	for _, svc := range services {
		state, err := runInstallCmd(ctx, ctl, "--user", "is-active", svc.unit)
		if err != nil {
			return fmt.Errorf("%s is not active after startup (state %q): %w", svc.unit, state, err)
		}
		if state != "active" {
			return fmt.Errorf("%s is not active after startup: %q", svc.unit, state)
		}
	}
	return nil
}

type detachedChildren struct{ worker, hub *exec.Cmd }

// Poll only our own unreleased children. Wait4 reaps an exited child, so
// remove its handle before rollback can signal a recycled PID.
func (c *detachedChildren) check() error {
	for _, slot := range []**exec.Cmd{&c.worker, &c.hub} {
		cmd := *slot
		if cmd == nil {
			continue
		}
		var status syscall.WaitStatus
		pid, err := syscall.Wait4(cmd.Process.Pid, &status, syscall.WNOHANG, nil)
		if err != nil {
			return err
		}
		if pid != 0 {
			*slot = nil
			_ = cmd.Process.Release()
			return fmt.Errorf("%s exited before startup completed (status %d)", cmd.Args[1], status.ExitStatus())
		}
	}
	return nil
}

func (c *detachedChildren) rollback() {
	for _, cmd := range []*exec.Cmd{c.hub, c.worker} {
		if cmd != nil {
			_ = cmd.Process.Signal(syscall.SIGTERM)
			timer := time.AfterFunc(2*time.Second, func() { _ = cmd.Process.Kill() })
			_ = cmd.Wait()
			timer.Stop()
		}
	}
}

func (c *detachedChildren) commit(home, root string) error {
	if err := c.check(); err != nil {
		return err
	}
	for _, s := range []struct {
		cmd    *exec.Cmd
		socket string
	}{{c.worker, transport.WorkerSocketPath(root)}, {c.hub, filepath.Join(home, "hub.sock")}} {
		if s.cmd == nil {
			continue
		}
		if pid, err := listenerPID(s.socket); err != nil || pid != s.cmd.Process.Pid {
			return fmt.Errorf("cannot verify new listener on %s (PID %d)", s.socket, pid)
		}
	}
	if c.hub != nil {
		f, err := os.CreateTemp(home, ".hub.pid-*")
		if err != nil {
			return err
		}
		defer os.Remove(f.Name())
		_, err = fmt.Fprintln(f, c.hub.Process.Pid)
		if err = errors.Join(err, f.Close()); err != nil {
			return err
		}
		if err = os.Rename(f.Name(), filepath.Join(home, "hub.pid")); err != nil {
			return err
		}
	}
	for _, cmd := range []*exec.Cmd{c.worker, c.hub} {
		if cmd != nil {
			_ = cmd.Process.Release()
		}
	}
	*c = detachedChildren{}
	return nil
}

func (c *detachedChildren) ensureDetachedServices(ctx context.Context, binary, hubHome, workRoot, distDir string, restart bool) (int, int, error) {
	if err := transport.EnsureServiceRoot(hubHome); err != nil {
		return 0, 0, err
	}
	if err := transport.EnsureServiceRoot(workRoot); err != nil {
		return 0, 0, err
	}

	if restart {
		if _, err := stopDetachedHub(ctx, hubHome); err != nil {
			return 0, 0, err
		}
		if _, err := stopDetachedWorker(ctx, workRoot); err != nil {
			return 0, 0, err
		}
	}

	workerPID, err := findWorkerPID(workRoot)
	if err != nil {
		return 0, 0, err
	}
	if workerPID != 0 && !workerSocketHealthy(ctx, workRoot) {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		return 0, 0, fmt.Errorf("%w: worker pid %d did not respond to health check; left running, use perilea up --restart to replace it", domain.ErrPrecondition, workerPID)
	}
	if workerPID == 0 {
		var err error
		c.worker, err = startDetachedProcess(binary, []string{"worker", "start", "--root", workRoot}, filepath.Join(workRoot, "worker.log"))
		if err != nil {
			return 0, 0, fmt.Errorf("start detached worker: %w", err)
		}
		workerPID = c.worker.Process.Pid
		if err := waitWorkerReady(ctx, workRoot, 10*time.Second, c); err != nil {
			return 0, 0, err
		}
	}

	hubPID, err := findHubPID(hubHome)
	if err != nil {
		return 0, 0, err
	}
	if hubPID != 0 && !hubSocketHealthy(ctx, hubHome) {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		return 0, 0, fmt.Errorf("%w: hub pid %d did not respond to health check; left running, use perilea up --restart to replace it", domain.ErrPrecondition, hubPID)
	}
	if hubPID == 0 {
		args := []string{"hub", "start", "--home", hubHome}
		if distDir != "" {
			args = append(args, "--dist-dir", distDir)
		}
		var err error
		c.hub, err = startDetachedProcess(binary, args, filepath.Join(hubHome, "hub.log"))
		if err != nil {
			return 0, 0, fmt.Errorf("start detached hub: %w", err)
		}
		hubPID = c.hub.Process.Pid
	}
	return workerPID, hubPID, nil
}

func startDetachedProcess(binary string, args []string, logPath string) (*exec.Cmd, error) {
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, err
	}
	defer logFile.Close()
	if err := logFile.Chmod(0600); err != nil {
		return nil, err
	}
	devNull, err := os.Open(os.DevNull)
	if err != nil {
		return nil, err
	}
	defer devNull.Close()

	cmd := exec.Command(binary, args...)
	cmd.Stdin = devNull
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.Env = filteredDaemonEnv(os.Environ())
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return cmd, nil
}

func filteredDaemonEnv(env []string) []string {
	out := make([]string, 0, len(env))
	for _, kv := range env {
		key, _, _ := strings.Cut(kv, "=")
		if domain.IsAgentEnvVar(key) {
			continue
		}
		out = append(out, kv)
	}
	return out
}

func waitWorkerReady(ctx context.Context, workRoot string, timeout time.Duration, c *detachedChildren) error {
	deadline := time.Now().Add(timeout)
	client := transport.NewWorkerClient(transport.WorkerSocketPath(workRoot))
	defer client.Close()
	for {
		if err := c.check(); err != nil {
			return err
		}
		probeCtx, cancel := context.WithTimeout(ctx, time.Second)
		health, err := client.Health(probeCtx)
		if err == nil && health.Status != "ok" {
			err = fmt.Errorf("unexpected Worker status %q", health.Status)
		}
		cancel()
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("local worker did not become ready within %s: %w", timeout, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

type healthReader interface {
	Health(ctx context.Context) (transport.HubHealthResponse, error)
}

func waitHubHealth(ctx context.Context, client healthReader, timeout time.Duration, c *detachedChildren) (transport.HubHealthResponse, error) {
	deadline := time.Now().Add(timeout)
	for {
		if err := c.check(); err != nil {
			return transport.HubHealthResponse{}, err
		}
		callCtx, cancel := context.WithTimeout(ctx, time.Second)
		health, err := client.Health(callCtx)
		cancel()
		if err == nil {
			return health, nil
		}
		if time.Now().After(deadline) {
			return transport.HubHealthResponse{}, fmt.Errorf("hub did not become healthy within %s: %w", timeout, err)
		}
		select {
		case <-ctx.Done():
			return transport.HubHealthResponse{}, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func workerSocketHealthy(ctx context.Context, workRoot string) bool {
	callCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	client := transport.NewWorkerClient(transport.WorkerSocketPath(workRoot))
	defer client.Close()
	health, err := client.Health(callCtx)
	return err == nil && health.Status == "ok"
}

func hubSocketHealthy(ctx context.Context, hubHome string) bool {
	callCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	health, err := transport.NewHubClient(filepath.Join(hubHome, "hub.sock")).Health(callCtx)
	return err == nil && health.Status == "ok"
}

func readPIDFile(path string) int {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil || pid <= 1 {
		return 0
	}
	return pid
}

func pidAlive(pid int) bool {
	if pid <= 1 {
		return false
	}
	if syscall.Kill(pid, 0) != nil {
		return false
	}
	// A zombie still accepts signal zero until its parent reaps it.
	// If process inspection fails, keep waiting rather than assuming exit.
	if runtime.GOOS == "linux" {
		raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if err != nil {
			return true
		}
		// The parenthesized command may itself contain spaces and ')'.
		end := strings.LastIndexByte(string(raw), ')')
		return end < 0 || end+2 >= len(raw) || raw[end+2] != 'Z'
	}
	out, err := exec.Command("/bin/ps", "-p", strconv.Itoa(pid), "-o", "stat=").Output()
	return err != nil || !strings.HasPrefix(strings.TrimSpace(string(out)), "Z")
}

func procArgs(pid int) []string {
	if runtime.GOOS == "linux" {
		raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
		if err != nil || len(raw) == 0 {
			return nil
		}
		return strings.Split(strings.TrimSuffix(string(raw), "\x00"), "\x00")
	}
	out, err := exec.Command("ps", "-ww", "-p", strconv.Itoa(pid), "-o", "args=").Output()
	if err != nil {
		return nil
	}
	return flattenedArgs(string(out))
}

func listenerPID(socketPath string) (int, error) {
	conn, err := net.Dial("unix", socketPath)
	if errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ECONNREFUSED) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	raw, err := conn.(*net.UnixConn).SyscallConn()
	if err != nil {
		return 0, err
	}
	var pid int
	if controlErr := raw.Control(func(fd uintptr) { pid, err = peerPID(int(fd)) }); controlErr != nil {
		return 0, controlErr
	}
	if err != nil {
		return 0, err
	}
	if pid <= 1 {
		return 0, fmt.Errorf("invalid peer PID %d", pid)
	}
	return pid, nil
}

func findHubPID(home string) (int, error) {
	return findServicePID(home, "hub", filepath.Join(home, "hub.sock"))
}

func findWorkerPID(root string) (int, error) {
	return findServicePID(root, "worker", transport.WorkerSocketPath(root))
}

func findServicePID(dir, kind, socket string) (int, error) {
	pid, err := listenerPID(socket)
	if err != nil {
		return 0, fmt.Errorf("inspect listener on %s: %w", socket, err)
	}
	if pid == 0 {
		return pidFileProcess(filepath.Join(dir, kind+".pid"), kind), nil
	}
	if !matchesListener(pid, kind, dir, socket) {
		return 0, fmt.Errorf("cannot verify listener PID %d as %s start for %s", pid, kind, dir)
	}
	return pid, nil
}

// Only a connected peer can supply the missing directory evidence.
// Cobra defaults belong to this CLI, not to the process being inspected.
func matchesListener(pid int, kind, dir, socket string) bool {
	args := procArgs(pid)
	cmd, path := parseService(args, kind)
	if cmd == nil {
		return false
	}
	if !filepath.IsAbs(path) {
		name := filepath.Base(args[0])
		if name != "perilea" && !strings.HasPrefix(name, "perilea-") {
			executable, err := os.Executable()
			if err != nil || name != filepath.Base(executable) {
				return false
			}
		}
	}
	if kind == "hub" {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if health, err := transport.NewHubClient(socket).Health(ctx); err == nil && filepath.IsAbs(health.HubHome) && canonicalPath("", health.HubHome) != canonicalPath("", dir) {
			return false
		}
	}
	if runtime.GOOS == "linux" && !filepath.IsAbs(path) {
		if path == "" {
			data, _ := os.ReadFile(fmt.Sprintf("/proc/%d/environ", pid))
			var home, base string
			for _, entry := range strings.Split(string(data), "\x00") {
				key, value, _ := strings.Cut(entry, "=")
				switch key {
				case "PERILEA_HOME":
					base = value
				case "HOME":
					home = value
				}
			}
			if base == "" && home != "" {
				base = filepath.Join(home, ".perilea")
			}
			if base != "" {
				path = filepath.Join(base, kind)
			}
		}
		if path != "" && !filepath.IsAbs(path) {
			if cwd, err := os.Readlink(fmt.Sprintf("/proc/%d/cwd", pid)); err == nil {
				path = filepath.Join(cwd, path)
			}
		}
	}
	return !filepath.IsAbs(path) || canonicalPath("", path) == canonicalPath("", dir)
}

func matchesService(args []string, kind, dir string) bool {
	configured := serviceDirectory(args, kind)
	return configured != "" && canonicalPath("", configured) == canonicalPath("", dir)
}

func pidFileProcess(path, kind string) int {
	pid := readPIDFile(path)
	if !pidAlive(pid) || !matchesService(procArgs(pid), kind, filepath.Dir(path)) {
		return 0
	}
	return pid
}

func stopDetachedHub(ctx context.Context, hubHome string) (bool, error) {
	pid, err := findHubPID(hubHome)
	if err != nil {
		return false, err
	}
	if pid == 0 {
		_ = os.Remove(filepath.Join(hubHome, "hub.pid"))
		return false, nil
	}
	if err := terminateAndWait(ctx, pid, 10*time.Second); err != nil {
		return false, fmt.Errorf("stop hub pid %d: %w", pid, err)
	}
	_ = os.Remove(filepath.Join(hubHome, "hub.pid"))
	return true, nil
}

func stopDetachedWorker(ctx context.Context, workRoot string) (bool, error) {
	pid, err := findWorkerPID(workRoot)
	if err != nil {
		return false, err
	}
	if pid == 0 {
		return false, nil
	}
	if err := terminateAndWait(ctx, pid, 10*time.Second); err != nil {
		return false, fmt.Errorf("stop worker pid %d: %w", pid, err)
	}
	return true, nil
}

func terminateAndWait(ctx context.Context, pid int, timeout time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := syscall.Kill(pid, syscall.SIGTERM); err != nil {
		if errors.Is(err, syscall.ESRCH) {
			return nil
		}
		return err
	}
	deadline := time.Now().Add(timeout)
	for pidAlive(pid) {
		if time.Now().After(deadline) {
			return fmt.Errorf("process %d did not exit within %s", pid, timeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	return nil
}

func defaultLocalNodeName() string {
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		return "local"
	}
	short, _, _ := strings.Cut(host, ".")
	if short == "" {
		return "local"
	}
	return short
}
