package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	taskstore "github.com/andrew-bierman/taskstore"
)

func runOnce(ctx context.Context, cfg *syncConfig, state taskstore.SyncState, fingerprint string, apply, jsonOut bool, stdout, stderr io.Writer) (int, error) {
	a, err := taskstore.Open(cfg.A)
	if err != nil {
		return 2, fmt.Errorf("open store a: %w", err)
	}
	b, err := taskstore.Open(cfg.B)
	if err != nil {
		return 2, fmt.Errorf("open store b: %w", err)
	}
	owner := taskstore.SyncSideA
	if cfg.Owner == "b" {
		owner = taskstore.SyncSideB
	}
	mirror := taskstore.SyncSideB
	if owner == taskstore.SyncSideB {
		mirror = taskstore.SyncSideA
	}
	hold := cfg.Hold.A
	if mirror == taskstore.SyncSideB {
		hold = cfg.Hold.B
	}
	if mirror == taskstore.SyncSideB {
		b = asMirror(b, cfg.B.Adapter, hold, cfg.Release.Claimant)
	}
	if mirror == taskstore.SyncSideA {
		a = asMirror(a, cfg.A.Adapter, hold, cfg.Release.Claimant)
	}
	var checkpointErr error
	opts, err := syncOptions(cfg, state, apply, func(s taskstore.SyncState) error {
		if err := writeSyncState(cfg.State, fingerprint, s); err != nil {
			checkpointErr = err
			return err
		}
		return nil
	})
	if err != nil {
		return 2, err
	}
	res, syncErr := taskstore.Sync(ctx, a, b, opts)
	if checkpointErr != nil {
		syncErr = checkpointErr
	}
	// A dry run only reports; an apply also repairs missing holds.
	var warnings []string
	var holdErr error
	if syncErr == nil {
		warnings, holdErr = holdCheck(ctx, a, b, cfg, res.State, hold, res.Actions, apply)
	}
	// Save even when the hold check failed: the sync itself already wrote.
	if apply && checkpointErr == nil {
		if err := writeSyncState(cfg.State, fingerprint, res.State); err != nil {
			return 1, fmt.Errorf("write state: %w", err)
		}
	}
	if jsonOut {
		reportJSON(stdout, cfg, apply, res, warnings, syncErr, holdErr)
	} else {
		reportHuman(stdout, cfg, apply, res, warnings, syncErr, holdErr)
	}
	if syncErr != nil && errors.Is(syncErr, taskstore.ErrSyncConflict) {
		return 3, syncErr
	}
	if holdErr != nil {
		return 1, holdErr
	}
	if syncErr != nil {
		return 1, syncErr
	}
	hasConflict := false
	for _, act := range res.Actions {
		if act.Kind == taskstore.SyncActionConflict {
			hasConflict = true
		}
	}
	if hasConflict || doubleDispatch(warnings) {
		return 3, nil
	}
	if err := res.Err(); err != nil && !onlyRunning(err) {
		return 1, err
	}
	return 0, nil
}

func holdCheck(ctx context.Context, a, b taskstore.TaskStore, cfg *syncConfig, state taskstore.SyncState, hold string, actions []taskstore.SyncAction, apply bool) ([]string, error) {
	owner := taskstore.SyncSideA
	if cfg.Owner == "b" {
		owner = taskstore.SyncSideB
	}
	mirror := taskstore.SyncSideB
	if owner == taskstore.SyncSideB {
		mirror = taskstore.SyncSideA
	}
	mirrorStore := a
	if mirror == taskstore.SyncSideB {
		mirrorStore = b
	}
	statusWritten := map[string]bool{}
	for _, act := range actions {
		// A refused write changed nothing, so whoever holds the task keeps it.
		if act.Kind == taskstore.SyncActionUpdate && act.Target == mirror && act.Err == nil {
			for _, f := range act.Fields {
				if f == taskstore.SyncStatus {
					if mirror == taskstore.SyncSideB {
						statusWritten[act.B] = true
					} else {
						statusWritten[act.A] = true
					}
				}
			}
		}
	}
	linked := map[string]bool{}
	for _, link := range state.Links {
		if mirror == taskstore.SyncSideB {
			linked[link.B] = true
		} else {
			linked[link.A] = true
		}
	}
	tasks, err := mirrorStore.List(ctx, taskstore.ListQuery{IncludeClosed: true})
	if err != nil {
		return nil, fmt.Errorf("hold check list: %w", err)
	}
	released, err := releasedMirrors(ctx, a, b, cfg, state)
	if err != nil {
		return nil, err
	}
	var warnings []string
	for _, t := range tasks {
		if !linked[t.ID] || t.Status == taskstore.StatusClosed {
			continue
		}
		if label := cfg.Release.Label; label != "" {
			tagged := slices.Contains(t.Labels, label)
			if released[t.ID] {
				if err := release(ctx, mirrorStore, t, label, hold, tagged, apply); err != nil {
					return warnings, err
				}
			} else if tagged && apply {
				if err := mirrorStore.RemoveLabel(ctx, t.ID, label); err != nil {
					return warnings, fmt.Errorf("unrelease %s: %w", t.ID, err)
				}
			}
			if strings.HasPrefix(t.Assignee, cfg.Release.Claimant) || (released[t.ID] && (t.Assignee == "" || assigneeMatchesHold(t.Assignee, hold))) {
				continue
			}
		}
		switch {
		case strings.TrimSpace(t.Assignee) == "":
			if !apply {
				warnings = append(warnings, fmt.Sprintf("NOT HELD: %s has no assignee; --apply sets %q", t.ID, hold))
				continue
			}
			assignee := hold
			if _, err := mirrorStore.Update(ctx, t.ID, taskstore.UpdateInput{Assignee: &assignee}); err != nil {
				return warnings, fmt.Errorf("hold check set %s on %s: %w", t.ID, hold, err)
			}
		case assigneeMatchesHold(t.Assignee, hold):
			// Held correctly.
		default:
			if statusWritten[t.ID] {
				// A status write (e.g. a board claim) replaced the hold; restore it.
				assignee := hold
				if _, err := mirrorStore.Update(ctx, t.ID, taskstore.UpdateInput{Assignee: &assignee}); err != nil {
					return warnings, fmt.Errorf("hold check restore %s on %s: %w", t.ID, hold, err)
				}
			} else {
				warnings = append(warnings, fmt.Sprintf("DOUBLE DISPATCH: %s assigned to %q, expected hold %q", t.ID, t.Assignee, hold))
			}
		}
	}
	return warnings, nil
}

// releasedMirrors returns the mirror ids whose owner task carries the release
// label.
func releasedMirrors(ctx context.Context, a, b taskstore.TaskStore, cfg *syncConfig, state taskstore.SyncState) (map[string]bool, error) {
	out := map[string]bool{}
	if cfg.Release.Label == "" {
		return out, nil
	}
	ownerStore := a
	if cfg.Owner == "b" {
		ownerStore = b
	}
	tasks, err := ownerStore.List(ctx, taskstore.ListQuery{})
	if err != nil {
		return nil, fmt.Errorf("release check list: %w", err)
	}
	labelled := map[string]bool{}
	for _, t := range tasks {
		labelled[t.ID] = slices.Contains(t.Labels, cfg.Release.Label)
	}
	for _, link := range state.Links {
		if cfg.Owner == "b" && labelled[link.B] {
			out[link.A] = true
		} else if cfg.Owner == "a" && labelled[link.A] {
			out[link.B] = true
		}
	}
	return out, nil
}

// release tags a mirror for the worker and lifts its hold. The label goes on
// first, so the task is never unheld and unmarked.
func release(ctx context.Context, store taskstore.TaskStore, t taskstore.Task, label, hold string, tagged, apply bool) error {
	if !apply {
		return nil
	}
	if !tagged {
		if err := store.AddLabel(ctx, t.ID, label); err != nil {
			return fmt.Errorf("release %s: %w", t.ID, err)
		}
	}
	if t.Status == taskstore.StatusOpen && assigneeMatchesHold(t.Assignee, hold) {
		none := ""
		if _, err := store.Update(ctx, t.ID, taskstore.UpdateInput{Assignee: &none}); err != nil {
			return fmt.Errorf("release %s: %w", t.ID, err)
		}
	}
	return nil
}

func doubleDispatch(warnings []string) bool {
	for _, w := range warnings {
		if strings.HasPrefix(w, "DOUBLE DISPATCH") {
			return true
		}
	}
	return false
}

func assigneeMatchesHold(assignee, hold string) bool {
	assignee = strings.TrimSpace(assignee)
	hold = strings.TrimSpace(hold)
	if assignee == "" || hold == "" {
		return false
	}
	if strings.EqualFold(assignee, hold) {
		return true
	}
	// Board qualifies a bare profile as "<principal>+<profile>".
	if i := strings.LastIndex(assignee, "+"); i >= 0 {
		return strings.EqualFold(assignee[i+1:], hold)
	}
	return false
}

func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "…"
}

func changeText(ch taskstore.SyncChange) string {
	if ch.A != "" || ch.B != "" {
		return fmt.Sprintf("%s: a=%q b=%q", ch.Field, truncate(ch.A, 40), truncate(ch.B, 40))
	}
	return fmt.Sprintf("%s: %q -> %q", ch.Field, truncate(ch.From, 40), truncate(ch.To, 40))
}

func reportHuman(w io.Writer, cfg *syncConfig, apply bool, res taskstore.SyncResult, warnings []string, syncErr, holdErr error) {
	mode := "DRY RUN"
	if apply {
		mode = "APPLY"
	}
	fmt.Fprintf(w, "mode: %s\n", mode)
	counts := map[taskstore.SyncActionKind]int{}
	errCount := 0
	for _, act := range res.Actions {
		counts[act.Kind]++
		if act.Err != nil {
			errCount++
		}
		var sb strings.Builder
		switch act.Kind {
		case taskstore.SyncActionCreate:
			fmt.Fprintf(&sb, "create -> %s: %q (a=%s b=%s)", act.Target, truncate(act.Title, 60), act.A, act.B)
		case taskstore.SyncActionUpdate:
			fmt.Fprintf(&sb, "update %s (a=%s b=%s)", act.Target, act.A, act.B)
			for _, ch := range act.Changes {
				fmt.Fprintf(&sb, " %s", changeText(ch))
			}
		case taskstore.SyncActionAdopt:
			fmt.Fprintf(&sb, "adopt (a=%s b=%s)", act.A, act.B)
		case taskstore.SyncActionDrift:
			fmt.Fprintf(&sb, "drift (a=%s b=%s)", act.A, act.B)
			for _, ch := range act.Changes {
				fmt.Fprintf(&sb, " %s", changeText(ch))
			}
		case taskstore.SyncActionConflict:
			fmt.Fprintf(&sb, "conflict (a=%s b=%s)", act.A, act.B)
			for _, ch := range act.Changes {
				fmt.Fprintf(&sb, " %s", changeText(ch))
			}
		case taskstore.SyncActionOrphan:
			fmt.Fprintf(&sb, "orphan %s (a=%s b=%s)", act.Target, act.A, act.B)
		default:
			fmt.Fprintf(&sb, "%s (a=%s b=%s)", act.Kind, act.A, act.B)
		}
		if act.Err != nil {
			fmt.Fprintf(&sb, " error: %v", act.Err)
		}
		fmt.Fprintln(w, sb.String())
	}
	for _, warning := range warnings {
		fmt.Fprintln(w, warning)
	}
	if syncErr != nil {
		fmt.Fprintf(w, "error: %v\n", syncErr)
	}
	if holdErr != nil {
		fmt.Fprintf(w, "error: %v\n", holdErr)
	}
	fmt.Fprintf(w, "summary: creates=%d updates=%d adopts=%d drifts=%d conflicts=%d orphans=%d errors=%d\n",
		counts[taskstore.SyncActionCreate], counts[taskstore.SyncActionUpdate], counts[taskstore.SyncActionAdopt],
		counts[taskstore.SyncActionDrift], counts[taskstore.SyncActionConflict], counts[taskstore.SyncActionOrphan], errCount)
	fmt.Fprintln(w, "Not synced: claims, assignees, comments, labels, dependencies")
}

type jsonAction struct {
	Kind    taskstore.SyncActionKind `json:"kind"`
	Target  taskstore.SyncSide       `json:"target,omitempty"`
	A       string                   `json:"a,omitempty"`
	B       string                   `json:"b,omitempty"`
	Title   string                   `json:"title,omitempty"`
	Fields  []taskstore.SyncField    `json:"fields,omitempty"`
	Changes []taskstore.SyncChange   `json:"changes,omitempty"`
	Err     string                   `json:"error,omitempty"`
}

type jsonReport struct {
	Mode      string       `json:"mode"`
	DryRun    bool         `json:"dry_run"`
	Actions   []jsonAction `json:"actions,omitempty"`
	Warnings  []string     `json:"warnings,omitempty"`
	Error     string       `json:"error,omitempty"`
	NotSynced []string     `json:"not_synced"`
}

func reportJSON(w io.Writer, cfg *syncConfig, apply bool, res taskstore.SyncResult, warnings []string, syncErr, holdErr error) {
	rep := jsonReport{Mode: "DRY RUN", DryRun: !apply, Warnings: warnings, NotSynced: []string{"claims", "assignees", "comments", "labels", "dependencies"}}
	if apply {
		rep.Mode = "APPLY"
	}
	for _, act := range res.Actions {
		ja := jsonAction{Kind: act.Kind, Target: act.Target, A: act.A, B: act.B, Title: act.Title, Fields: act.Fields, Changes: act.Changes}
		if act.Err != nil {
			ja.Err = act.Err.Error()
		}
		rep.Actions = append(rep.Actions, ja)
	}
	if syncErr != nil {
		rep.Error = syncErr.Error()
	} else if holdErr != nil {
		rep.Error = holdErr.Error()
	}
	raw, _ := json.Marshal(rep)
	fmt.Fprintln(w, string(raw))
}
