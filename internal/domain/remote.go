package domain

import (
	"fmt"
	"path"
	"regexp"
	"strings"
)

var (
	sshTargetPattern      = regexp.MustCompile(`^([A-Za-z_][A-Za-z0-9._-]{0,31}@)?[A-Za-z0-9][A-Za-z0-9._-]{0,252}$`)
	remoteWorkRootPattern = regexp.MustCompile(`^[A-Za-z0-9._/+@-]+$`)
	assetNamePattern      = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)
)

func ValidateSSHTarget(target string) error {
	if !sshTargetPattern.MatchString(target) {
		return fmt.Errorf("%w: invalid SSH target %q", ErrInvalidArgument, target)
	}
	return nil
}

func ValidateRemoteWorkRoot(root string) error {
	if !path.IsAbs(root) || path.Clean(root) != root || !remoteWorkRootPattern.MatchString(root) {
		return fmt.Errorf("%w: invalid remote work root %q", ErrInvalidArgument, root)
	}
	if len(path.Join(root, "worker.sock")) > 104 {
		return fmt.Errorf("%w: worker socket path under %q exceeds 104 bytes", ErrInvalidArgument, root)
	}
	return nil
}

func ValidateEphemeralWorkRoot(root string) error {
	if err := ValidateRemoteWorkRoot(root); err != nil {
		return err
	}

	segments := strings.Split(root[1:], "/")
	minDepth := 2
	switch segments[0] {
	case "etc", "usr", "bin", "sbin", "lib", "lib64", "dev", "proc", "sys", "boot", "root":
		return fmt.Errorf("%w: ephemeral work root %q is under a protected system directory", ErrInvalidArgument, root)
	case "home", "Users":
		minDepth = 3
	}
	if len(segments) < minDepth {
		return fmt.Errorf("%w: ephemeral work root %q must have at least %d path segments", ErrInvalidArgument, root, minDepth)
	}
	return nil
}

func ValidAssetName(name string) bool {
	return assetNamePattern.MatchString(name)
}
