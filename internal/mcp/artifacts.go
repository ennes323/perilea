package mcp

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/ennes323/perilea/internal/domain"
	"github.com/ennes323/perilea/internal/transport"
)

type artifactInput struct {
	Action     string `json:"action" jsonschema:"One of list, pin, unpin, pull, fetch, checkout"`
	RunID      string `json:"run_id,omitempty" jsonschema:"Required unless pinning or unpinning by artifact ID"`
	ArtifactID string `json:"artifact_id,omitempty" jsonschema:"Artifact ID for pin or unpin"`
	Name       string `json:"name,omitempty" jsonschema:"Required for pull, fetch, or for pin or unpin by run ID"`
	DestPath   string `json:"dest_path,omitempty" jsonschema:"Local file path required for fetch"`
	DestDir    string `json:"dest_dir,omitempty" jsonschema:"Local directory required for checkout"`
}

type fetchResult struct {
	RunID     string `json:"run_id"`
	Name      string `json:"name"`
	DestPath  string `json:"dest_path"`
	SizeBytes int64  `json:"size_bytes"`
	SHA256    string `json:"sha256"`
}

type checkoutResult struct {
	RunID          string `json:"run_id"`
	DestDir        string `json:"dest_dir"`
	FilesExtracted int    `json:"files_extracted"`
}

type artifactClient interface {
	transport.HealthReader
	transport.ArtifactFetcher
	transport.CheckoutReader
	ListArtifacts(ctx context.Context, runID string) ([]domain.Artifact, error)
	PinArtifact(ctx context.Context, req transport.PinArtifactRequest) (domain.Artifact, error)
	PullArtifact(ctx context.Context, req transport.PullArtifactRequest) (domain.Artifact, error)
}

func manageArtifact(ctx context.Context, client artifactClient, in artifactInput) (any, error) {
	switch in.Action {
	case "list":
		if in.RunID == "" {
			return nil, fmt.Errorf("list requires run_id")
		}
		return client.ListArtifacts(ctx, in.RunID)
	case "pin", "unpin":
		byID := in.ArtifactID != "" && in.RunID == "" && in.Name == ""
		byName := in.ArtifactID == "" && in.RunID != "" && in.Name != ""
		if !byID && !byName {
			return nil, fmt.Errorf("%w: %s requires artifact_id or run_id and name, exclusively", domain.ErrInvalidArgument, in.Action)
		}
		return client.PinArtifact(ctx, transport.PinArtifactRequest{
			ArtifactID: in.ArtifactID, RunID: in.RunID, Name: in.Name, Pinned: in.Action == "pin",
		})
	case "pull":
		if in.RunID == "" || in.Name == "" {
			return nil, fmt.Errorf("pull requires run_id and name")
		}
		if err := transport.RequireCapability(ctx, client, transport.CapabilityArtifactProtection, "pull"); err != nil {
			return nil, err
		}
		return client.PullArtifact(ctx, transport.PullArtifactRequest{RunID: in.RunID, Name: in.Name})
	case "fetch":
		if in.RunID == "" || in.Name == "" || in.DestPath == "" {
			return nil, fmt.Errorf("fetch requires run_id, name, and dest_path")
		}
		return fetchArtifact(ctx, client, in)
	case "checkout":
		if in.RunID == "" || in.DestDir == "" {
			return nil, fmt.Errorf("checkout requires run_id and dest_dir")
		}
		return checkoutRun(ctx, client, in)
	default:
		return nil, fmt.Errorf("invalid artifact action %q", in.Action)
	}
}

func fetchArtifact(ctx context.Context, client transport.ArtifactFetcher, in artifactInput) (fetchResult, error) {
	var metadata transport.ArtifactMetadata
	if err := transport.FetchArtifactFile(ctx, client, in.RunID, in.Name, in.DestPath, &metadata); err != nil {
		return fetchResult{}, err
	}
	return fetchResult{
		RunID: in.RunID, Name: in.Name, DestPath: in.DestPath, SizeBytes: metadata.SizeBytes, SHA256: metadata.SHA256,
	}, nil
}

func checkoutRun(ctx context.Context, client transport.CheckoutReader, in artifactInput) (checkoutResult, error) {
	if err := os.MkdirAll(in.DestDir, 0o755); err != nil {
		return checkoutResult{}, err
	}
	count, err := transport.ExtractCheckout(ctx, client, in.RunID, in.DestDir)
	if err != nil {
		switch {
		case errors.Is(err, transport.ErrUnsafeCheckoutPath):
			return checkoutResult{}, fmt.Errorf("unsafe checkout path: %w", err)
		case errors.Is(err, transport.ErrUnsupportedCheckoutEntry):
			return checkoutResult{}, fmt.Errorf("unsupported checkout entry type: %w", err)
		default:
			return checkoutResult{}, err
		}
	}
	return checkoutResult{RunID: in.RunID, DestDir: in.DestDir, FilesExtracted: count}, nil
}
