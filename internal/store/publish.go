package store

import (
	"context"
	"fmt"

	"github.com/ennes323/perilea/internal/domain"
)

// RunOutput is one artifact of a run and the places that hold its file.
type RunOutput struct {
	// Artifact.RunID may be empty; it then means PublishRunOutputsParams.RunID.
	Artifact domain.Artifact
	// The store sets ArtifactID of each location to the saved artifact.
	Locations []domain.ArtifactLocation
}

type PublishRunOutputsParams struct {
	RunID   string
	Outputs []RunOutput
	// State, when set, applies in the same transaction as UpdateRunState would. Its RunID
	// may be empty. Event additionally needs a terminal State, as TransitionRunTerminalWithEvent does.
	State *UpdateRunStateParams
	Event *domain.Event
}

type PublishRunOutputsResult struct {
	// Artifacts follows the order of Outputs, with the saved locations of each.
	Artifacts []domain.Artifact
	// Run, Event, and Applied stay zero when State is nil.
	Run     domain.Run
	Event   domain.Event
	Applied bool
}

// PublishRunOutputs upserts the artifacts and locations of a run, and optionally its state,
// in one transaction. Any error, including a terminal run, saves nothing. A stale State
// report still saves the outputs and returns Applied false.
func (s *Store) PublishRunOutputs(ctx context.Context, params PublishRunOutputsParams) (PublishRunOutputsResult, error) {
	var result PublishRunOutputsResult
	if params.RunID == "" {
		return result, fmt.Errorf("%w: run ID is required", domain.ErrInvalidArgument)
	}
	artifacts := make([]domain.Artifact, len(params.Outputs))
	for i, output := range params.Outputs {
		art := output.Artifact
		if art.RunID == "" {
			art.RunID = params.RunID
		}
		if art.RunID != params.RunID {
			return result, fmt.Errorf("%w: artifact %q belongs to run %s, not %s",
				domain.ErrInvalidArgument, art.Name, art.RunID, params.RunID)
		}
		// An older Hub may have admitted a name that new submissions reject.
		// Keep its exact ledger key so the terminal report can release the GPU.
		if err := validateArtifactMetadata(art); err != nil {
			return result, err
		}
		for _, loc := range output.Locations {
			if err := validateArtifactLocation(loc); err != nil {
				return result, err
			}
		}
		artifacts[i] = art
	}
	var state UpdateRunStateParams
	var encoded stateReportJSON
	if params.State != nil {
		state = *params.State
		if state.RunID == "" {
			state.RunID = params.RunID
		}
		if state.RunID != params.RunID {
			return result, fmt.Errorf("%w: state report is for run %s, not %s", domain.ErrInvalidArgument, state.RunID, params.RunID)
		}
		var err error
		if encoded, err = encodeStateReport(state); err != nil {
			return result, err
		}
	} else if params.Event != nil {
		return result, fmt.Errorf("%w: an event requires a terminal state report", domain.ErrInvalidArgument)
	}

	err := s.WriteTx(ctx, func(tx *Tx) error {
		result = PublishRunOutputsResult{}
		for i, art := range artifacts {
			saved, err := upsertArtifact(ctx, tx, art)
			if err != nil {
				return err
			}
			for _, loc := range params.Outputs[i].Locations {
				loc.ArtifactID = saved.ID
				location, err := upsertArtifactLocation(ctx, tx, loc)
				if err != nil {
					return err
				}
				saved.Locations = append(saved.Locations, location)
			}
			result.Artifacts = append(result.Artifacts, saved)
		}
		if params.State == nil {
			return nil
		}
		var err error
		result.Run, result.Event, result.Applied, err = applyRunState(ctx, tx, state, encoded, params.Event)
		return err
	})
	if err != nil {
		return PublishRunOutputsResult{}, err
	}
	return result, nil
}
