package worker

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

const accessExecute = 1 // POSIX X_OK

var argvVariable = regexp.MustCompile(`\${PERILEA_[A-Za-z0-9_]+}|\$PERILEA_[A-Za-z0-9_]+|{[^{}]+}`)

// executionEnv gives the argument list and the complete environment of a run, with the
// variables of the calling process as the base.
func executionEnv(spec transport.RunSpec, outDir, weightsDir string) (argv, env []string, err error) {
	parent := inheritedEnv(os.Environ())
	argv, overlay, err := executionOverlay(spec, outDir, weightsDir, parent)
	if err != nil {
		return nil, nil, err
	}
	return argv, mergeEnv(parent, overlay), nil
}

// inheritedEnv drops the variables of agent tools from a process environment.
func inheritedEnv(environ []string) map[string]string {
	values := make(map[string]string, len(environ))
	for _, entry := range environ {
		name, value, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(name, "PERILEA_") || name == "CLAUDECODE" || strings.HasPrefix(name, "T3CODE_") ||
			strings.HasPrefix(name, "CLAUDE_CODE_") || strings.HasPrefix(name, "CODEX_") ||
			strings.HasPrefix(name, "ANTIGRAVITY_") || strings.HasPrefix(name, "NOEMA_") {
			continue
		}
		values[name] = value
	}
	return values
}

func mergeEnv(base, overlay map[string]string) []string {
	merged := make(map[string]string, len(base)+len(overlay))
	maps.Copy(merged, base)
	maps.Copy(merged, overlay)
	env := make([]string, 0, len(merged))
	for name, value := range merged {
		env = append(env, name+"="+value)
	}
	slices.Sort(env)
	return env
}

// executionOverlay gives the argument list and the variables that Perilea sets for a run on top of
// the parent environment. Only the overlay is stored with the run, so parent secrets stay out of spec.json.
func executionOverlay(spec transport.RunSpec, outDir, weightsDir string, parent map[string]string) (argv []string, overlay map[string]string, err error) {
	runVars := map[string]string{
		"PERILEA_RUN_ID":      spec.RunID,
		"PERILEA_RUN_NAME":    spec.RunName,
		"PERILEA_OUTPUT_DIR":  outDir,
		"PERILEA_WEIGHTS_DIR": weightsDir,
	}
	// Legacy Worker requests can carry an unnamed default directory.
	names := slices.DeleteFunc(slices.Collect(maps.Keys(spec.DataDirs)), func(name string) bool { return name == "" })
	if err := domain.ValidateEnvNames("dataset", names); err != nil {
		return nil, nil, err
	}
	if err := domain.ValidateEnvNames("ref", slices.Collect(maps.Keys(spec.Refs))); err != nil {
		return nil, nil, err
	}
	for name, path := range spec.DataDirs {
		if name == "" || len(spec.DataDirs) == 1 {
			runVars["PERILEA_DATA_DIR"] = path
		}
		if name != "" {
			runVars["PERILEA_DATA_"+domain.EnvVarToken(name)+"_DIR"] = path
			runVars["PERILEA_DATA_"+strings.ToUpper(name)+"_DIR"] = path
		}
	}
	for alias, path := range spec.Refs {
		runVars["PERILEA_REF_"+domain.EnvVarToken(alias)] = path
		runVars["PERILEA_REF_"+strings.ToUpper(alias)] = path
	}
	if spec.UpstreamManifestPath != "" {
		runVars[domain.EnvUpstreamManifest] = spec.UpstreamManifestPath
	}
	// An empty CUDA_VISIBLE_DEVICES hides every GPU from a run without an allocation.
	gpuVars := map[string]string{
		"CUDA_DEVICE_ORDER":    "PCI_BUS_ID",
		"CUDA_VISIBLE_DEVICES": strings.Join(spec.GPUIDs, ","),
	}
	overlay = map[string]string{"PYTHONUNBUFFERED": "1"}
	for name, value := range spec.Env {
		if name == "" || strings.ContainsAny(name, "=\x00") || strings.ContainsRune(value, 0) {
			return nil, nil, fmt.Errorf("%w: invalid env variable %q", domain.ErrInvalidArgument, name)
		}
		if _, reserved := runVars[name]; reserved {
			continue
		}
		if _, reserved := gpuVars[name]; reserved {
			continue
		}
		overlay[name] = value
		if strings.HasPrefix(name, "PERILEA_") {
			runVars[name] = value
		}
	}
	maps.Copy(overlay, gpuVars)
	maps.Copy(overlay, runVars)

	argv = make([]string, len(spec.Command))
	for i, arg := range spec.Command {
		argv[i] = argvVariable.ReplaceAllStringFunc(arg, func(token string) string {
			if name, ok := strings.CutPrefix(token, "$"); ok {
				if value, ok := runVars[strings.Trim(name, "{}")]; ok {
					return value
				}
			} else if value, ok := spec.MatrixVars[token[1:len(token)-1]]; ok {
				return fmt.Sprint(value)
			}
			return token
		})
	}

	if spec.VenvPath != "" {
		venv, err := filepath.Abs(spec.VenvPath)
		if err != nil {
			return nil, nil, err
		}
		bin := filepath.Join(venv, "bin")
		path := bin
		runPath, set := overlay["PATH"]
		if !set {
			runPath = parent["PATH"]
		}
		if runPath != "" {
			path += string(os.PathListSeparator) + runPath
		}
		if len(argv) > 0 && argv[0] != "" && !strings.ContainsRune(argv[0], filepath.Separator) {
			resolved := lookPathIn(path, argv[0])
			if resolved == "" {
				return nil, nil, fmt.Errorf("%w: executable %q not found in venv or run PATH", domain.ErrInvalidArgument, argv[0])
			}
			argv[0] = resolved
		}
		overlay["PATH"] = path
		overlay["VIRTUAL_ENV"] = venv
	}
	return argv, overlay, nil
}

func lookPathIn(path, executable string) string {
	for _, dir := range filepath.SplitList(path) {
		if !filepath.IsAbs(dir) {
			continue
		}
		candidate := filepath.Join(dir, executable)
		if info, err := os.Stat(candidate); err == nil && info.Mode().IsRegular() && syscall.Access(candidate, accessExecute) == nil {
			return candidate
		}
	}
	return ""
}
