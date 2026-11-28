package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/steveyegge/beads/internal/storage"
	"github.com/steveyegge/beads/internal/storage/domain"
	"github.com/steveyegge/beads/internal/types"
)

func createIssueWithDependencies(ctx context.Context, tx storage.Transaction, issue *types.Issue, parentID string, deps []domain.DependencySpec, waitsFor *domain.WaitsForSpec, actor string) error {
	if parentID != "" {
		// A structural parent must exist here even when the created ID and
		// parent would otherwise be treated as a cross-prefix dependency.
		if _, err := tx.GetIssue(ctx, parentID); err != nil {
			return fmt.Errorf("check parent issue %s: %w", parentID, err)
		}
	}
	firstSource := true
	for _, dep := range deps {
		if dep.Type != types.DepDiscoveredFrom {
			continue
		}
		if !strings.HasPrefix(dep.TargetID, "external:") {
			source, err := tx.GetIssue(ctx, dep.TargetID)
			switch {
			case err == nil:
				if firstSource {
					issue.SourceRepo = source.SourceRepo
				}
			case errors.Is(err, storage.ErrNotFound):
				// AddDependency normally validates local targets. A forced
				// issue ID from another prefix must not make this database's
				// missing source look like a valid cross-rig reference.
				prefix, configErr := tx.GetConfig(ctx, "issue_prefix")
				if configErr != nil {
					return configErr
				}
				if prefix != "" && strings.HasPrefix(dep.TargetID, prefix+"-") {
					return fmt.Errorf("provenance source %s: %w", dep.TargetID, err)
				}
			default:
				return fmt.Errorf("read provenance source %s: %w", dep.TargetID, err)
			}
		}
		firstSource = false
	}
	if err := tx.CreateIssue(ctx, issue, actor); err != nil {
		return err
	}

	add := func(target string, kind types.DependencyType, reverse bool, metadata string) error {
		dep := &types.Dependency{IssueID: issue.ID, DependsOnID: target, Type: kind, Metadata: metadata}
		if reverse {
			dep.IssueID, dep.DependsOnID = dep.DependsOnID, dep.IssueID
		}
		if err := tx.AddDependency(ctx, dep, actor); err != nil {
			return fmt.Errorf("add %s dependency %s -> %s: %w", kind, dep.IssueID, dep.DependsOnID, err)
		}
		return nil
	}
	if parentID != "" {
		if err := add(parentID, types.DepParentChild, false, ""); err != nil {
			return err
		}
	}
	for _, spec := range deps {
		if err := add(spec.TargetID, spec.Type, spec.SwapDirection, spec.Metadata); err != nil {
			return err
		}
	}
	if waitsFor != nil {
		metadata, err := json.Marshal(types.WaitsForMeta{Gate: waitsFor.Gate})
		if err != nil {
			return fmt.Errorf("serialize waits-for metadata: %w", err)
		}
		return add(waitsFor.SpawnerID, types.DepWaitsFor, false, string(metadata))
	}
	return nil
}

// Atlas drops stderr or stdout depending on the exit code. A lost commit
// acknowledgement needs a distinct JSON result, not a retryable failure or a
// successful issue object. Do not include raw backend diagnostics in stdout.
func reportUncertainCreate(id string, err error) {
	WarnError("create commit for %s was not confirmed: %v", id, err)
	const message = "Check whether the candidate issue exists before retrying."
	if jsonOutput {
		outputJSON(map[string]any{
			"create_outcome": "commit_unknown",
			"candidate_id":   id,
			"retryable":      false,
			"message":        message,
		})
	} else {
		fmt.Printf("Creation of %s is unconfirmed. %s\n", id, message)
	}
}
