package syncer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/ennes323/perilea/internal/domain"
)

type EnvBuildError struct {
	Kind string
	Msg  string
	Err  error
}

func (e *EnvBuildError) Error() string {
	if e.Err == nil {
		return e.Msg
	}
	return e.Msg + ": " + e.Err.Error()
}

func (e *EnvBuildError) Unwrap() error { return e.Err }

type EnvCache struct {
	baseDir  string
	uvBinary string
}

type envReadyMarker struct {
	EnvHash   string          `json:"env_hash"`
	UVVersion string          `json:"uv_version"`
	BuiltAt   time.Time       `json:"built_at"`
	Preflight json.RawMessage `json:"preflight"`
}

func NewEnvCache(baseDir string) *EnvCache {
	return &EnvCache{baseDir: baseDir}
}

func (c *EnvCache) Ready(envHash string) (envPath string, preflight json.RawMessage, ok bool) {
	if !lowercaseHex(envHash, 64) {
		return "", nil, false
	}
	envPath, err := filepath.Abs(filepath.Join(c.baseDir, envHash))
	if err != nil {
		return "", nil, false
	}
	info, err := os.Lstat(envPath)
	if err != nil || !info.IsDir() {
		return "", nil, false
	}
	markerFile, err := openRegular(envPath + ".ready")
	if err != nil {
		return "", nil, false
	}
	defer markerFile.Close()
	data, err := io.ReadAll(markerFile)
	if err != nil {
		return "", nil, false
	}
	var marker envReadyMarker
	if err := json.Unmarshal(data, &marker); err != nil || marker.EnvHash != envHash ||
		len(marker.Preflight) == 0 || marker.Preflight[0] != '{' {
		return "", nil, false
	}
	python := filepath.Join(envPath, "bin", "python")
	info, err = os.Stat(python)
	if err != nil || !info.Mode().IsRegular() {
		return "", nil, false
	}
	// The absolute path keeps the executable check independent of PATH.
	if _, err := exec.LookPath(python); err != nil {
		return "", nil, false
	}
	return envPath, marker.Preflight, true
}

func (c *EnvCache) List() ([]string, error) {
	entries, err := os.ReadDir(c.baseDir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var hashes []string
	for _, entry := range entries {
		if entry.IsDir() {
			if _, _, ready := c.Ready(entry.Name()); ready {
				hashes = append(hashes, entry.Name())
			}
		}
	}
	return hashes, nil
}

func (c *EnvCache) IsLocked(envHash string) bool {
	if !lowercaseHex(envHash, 64) {
		return false
	}
	lock, err := os.OpenFile(filepath.Join(c.baseDir, envHash+".lock"), os.O_RDWR|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return false
	}
	defer lock.Close()
	err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	return errors.Is(err, syscall.EWOULDBLOCK)
}

func (c *EnvCache) Build(ctx context.Context, envHash string, files domain.EnvFiles) (envPath string, preflight json.RawMessage, err error) {
	if !lowercaseHex(envHash, 64) || files.Hash() != envHash {
		return "", nil, fmt.Errorf("%w: invalid or mismatched environment hash %q", domain.ErrInvalidArgument, envHash)
	}
	if err := ctx.Err(); err != nil {
		return "", nil, interruptedEnvBuild(err)
	}
	envPath, err = filepath.Abs(filepath.Join(c.baseDir, envHash))
	if err != nil {
		return "", nil, err
	}
	if err := os.MkdirAll(filepath.Dir(envPath), 0o755); err != nil {
		return "", nil, err
	}
	lock, err := os.OpenFile(envPath+".lock", os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return "", nil, err
	}
	// An explicit LOCK_UN would also unlock the copy inherited by uv.
	defer lock.Close()
	if err := lockExclusiveContext(ctx, lock); err != nil {
		if ctx.Err() != nil {
			return "", nil, interruptedEnvBuild(ctx.Err())
		}
		return "", nil, err
	}
	if err := ctx.Err(); err != nil {
		return "", nil, interruptedEnvBuild(err)
	}
	if path, probe, ready := c.Ready(envHash); ready {
		return path, probe, nil
	}
	uv := c.uvBinary
	if uv == "" {
		uv, err = FindUV()
		if err != nil {
			return "", nil, &EnvBuildError{Kind: "uv_missing", Msg: "locate uv", Err: err}
		}
	}
	// Clear a stale marker before recreating its directory.
	if err := os.Remove(envPath + ".ready"); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return "", nil, err
	}
	projectDir := envPath + ".project"
	if err := os.MkdirAll(projectDir, 0o755); err != nil {
		return "", nil, err
	}
	if err := writeEnvFile(filepath.Join(projectDir, "pyproject.toml"), []byte(files.PyProject)); err != nil {
		return "", nil, err
	}
	if err := writeEnvFile(filepath.Join(projectDir, "uv.lock"), []byte(files.UVLock)); err != nil {
		return "", nil, err
	}
	if files.PythonVersion != "" {
		if err := writeEnvFile(filepath.Join(projectDir, ".python-version"), []byte(files.PythonVersion)); err != nil {
			return "", nil, err
		}
	}
	if _, err := os.Stat(filepath.Join(envPath, "pyvenv.cfg")); errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
		if err := removeGeneratedTree(envPath); err != nil {
			return "", nil, err
		}
	} else if err != nil {
		return "", nil, err
	}

	if err := syncEnv(ctx, uv, envPath, projectDir, files.Python, lock); err != nil {
		return "", nil, err
	}
	preflight, err = probeEnv(ctx, envPath)
	if err != nil {
		return "", nil, err
	}
	marker, err := json.Marshal(envReadyMarker{
		EnvHash:   envHash,
		UVVersion: toolVersion(ctx, uv),
		BuiltAt:   time.Now().UTC(),
		Preflight: preflight,
	})
	if err != nil {
		return "", nil, err
	}
	if err := ctx.Err(); err != nil {
		return "", nil, interruptedEnvBuild(err)
	}
	if err := writeEnvFile(envPath+".ready", marker); err != nil {
		return "", nil, err
	}
	return envPath, preflight, nil
}

func interruptedEnvBuild(err error) *EnvBuildError {
	return &EnvBuildError{Kind: "interrupted", Msg: "environment build interrupted", Err: err}
}

func syncEnv(ctx context.Context, uv, envPath, projectDir, python string, lock *os.File) error {
	log, err := os.OpenFile(envPath+".log", os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer log.Close()
	args := []string{"sync", "--frozen", "--no-install-project"}
	if python != "" {
		args = append(args, "--python", python)
	}
	cmd := exec.CommandContext(ctx, uv, args...)
	cmd.Dir = projectDir
	cmd.Env = append(cmd.Environ(), "UV_PROJECT_ENVIRONMENT="+envPath)
	cmd.ExtraFiles = []*os.File{lock}
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Run(); err != nil {
		buildErr := &EnvBuildError{Kind: "sync_failed", Msg: "uv sync failed", Err: err}
		if ctx.Err() != nil {
			buildErr = interruptedEnvBuild(ctx.Err())
		}
		if info, statErr := log.Stat(); statErr == nil {
			const tailSize = 8 << 10
			offset := max(0, info.Size()-tailSize)
			tail := make([]byte, info.Size()-offset)
			if n, _ := log.ReadAt(tail, offset); n > 0 {
				buildErr.Msg += "\n" + strings.TrimSpace(string(tail[:n]))
			}
		}
		return buildErr
	}
	return nil
}

func probeEnv(ctx context.Context, envPath string) (json.RawMessage, error) {
	probeCtx, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()
	cmd := exec.CommandContext(probeCtx, filepath.Join(envPath, "bin", "python"), "-c", envProbe)
	cmd.Dir = envPath
	cmd.WaitDelay = 100 * time.Millisecond
	output, err := cmd.Output()
	if ctx.Err() != nil {
		return nil, interruptedEnvBuild(ctx.Err())
	}
	if err != nil {
		failure := &EnvBuildError{Kind: "preflight_failed", Msg: "environment preflight failed", Err: err}
		if probeCtx.Err() != nil {
			failure.Err = probeCtx.Err()
		} else if exit, ok := err.(*exec.ExitError); ok && len(exit.Stderr) > 0 {
			failure.Msg += "\n" + strings.TrimSpace(string(exit.Stderr))
		}
		return nil, failure
	}
	output = bytes.TrimSpace(output)
	if len(output) == 0 || output[0] != '{' || !json.Valid(output) {
		return nil, &EnvBuildError{Kind: "preflight_failed", Msg: "environment preflight did not return a JSON object"}
	}
	return output, nil
}

func writeEnvFile(path string, data []byte) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".env-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, writeErr := file.Write(data)
	closeErr := file.Close()
	if writeErr != nil || closeErr != nil {
		return errors.Join(writeErr, closeErr)
	}
	return os.Rename(file.Name(), path)
}

const envProbe = `
import json
import platform
import sys

info = dict(
    python=platform.python_version(),
    executable=sys.executable,
    platform=platform.platform(),
    torch=None,
    torch_cuda=None,
    cuda_available=None,
    cuda_device_count=None,
    cudnn=None,
)
try:
    import torch
except ImportError:
    pass
else:
    info.update(
        torch=torch.__version__,
        torch_cuda=torch.version.cuda,
        cuda_available=torch.cuda.is_available(),
        cuda_device_count=torch.cuda.device_count(),
        cudnn=torch.backends.cudnn.version(),
    )
print(json.dumps(info))
`
