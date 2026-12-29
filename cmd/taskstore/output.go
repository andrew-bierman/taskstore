package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
	"unicode"

	"github.com/andrew-bierman/taskstore"
)

// Exit codes are a public contract documented in README.md; never renumber
// them.
const (
	// exitOK reports success.
	exitOK = 0
	// exitError reports an adapter failure or any error without its own code.
	exitError = 1
	// exitUsage reports bad arguments, bad input, or a bad config.
	exitUsage = 2
	// exitNotFound reports taskstore.ErrNotFound.
	exitNotFound = 3
	// exitLostRace reports taskstore.ErrLostRace.
	exitLostRace = 4
	// exitNotOwner reports taskstore.ErrNotOwner.
	exitNotOwner = 5
	// exitUnsupported reports taskstore.ErrUnsupported.
	exitUnsupported = 6
	// exitReadOnly reports taskstore.ErrReadOnly.
	exitReadOnly = 7
	// exitFrozen reports taskstore.ErrFrozen.
	exitFrozen = 8
	// exitOutputLimit reports taskstore.ErrOutputLimit.
	exitOutputLimit = 9
)

// sentinels maps library errors to their JSON code and exit code. The codes
// that exist in command protocol v1 keep their protocol spelling.
var sentinels = []struct {
	err  error
	code string
	exit int
}{
	{taskstore.ErrNotFound, "not_found", exitNotFound},
	{taskstore.ErrLostRace, "lost_race", exitLostRace},
	{taskstore.ErrNotOwner, "not_owner", exitNotOwner},
	{taskstore.ErrFrozen, "frozen", exitFrozen},
	{taskstore.ErrUnsupported, "unsupported", exitUnsupported},
	{taskstore.ErrReadOnly, "read_only", exitReadOnly},
	{taskstore.ErrOutputLimit, "output_limit", exitOutputLimit},
	{taskstore.ErrInvalidConfig, "invalid_config", exitUsage},
}

// usageError reports a command line the user has to fix.
type usageError struct{ message string }

func (e *usageError) Error() string { return e.message }

func usageErrorf(format string, args ...any) error {
	return &usageError{fmt.Sprintf(format, args...)}
}

// asUsageError turns an error from the flag package into a usageError.
func asUsageError(err error) error {
	var usage *usageError
	if errors.As(err, &usage) {
		return err
	}
	return &usageError{err.Error()}
}

// classify returns the JSON error code and exit code for err.
func classify(err error) (string, int) {
	var usage *usageError
	if errors.As(err, &usage) {
		return "usage", exitUsage
	}
	for _, s := range sentinels {
		if errors.Is(err, s.err) {
			return s.code, s.exit
		}
	}
	var adapter *taskstore.AdapterError
	if errors.As(err, &adapter) {
		return "adapter_error", exitError
	}
	return "error", exitError
}

type errorDetail struct {
	// Code is the stable machine-readable error code.
	Code string `json:"code"`
	// Message is the human-readable error text.
	Message string `json:"message"`
	// Owner is the current holder of the task when a claim was lost to one.
	Owner string `json:"owner,omitempty"`
	// Category is the failure domain of an adapter_error.
	Category string `json:"category,omitempty"`
}

// fail reports err on stderr and returns its exit code.
func (a *app) fail(err error) int {
	code, exit := classify(err)
	if a.json {
		detail := errorDetail{Code: code, Message: err.Error()}
		var lost *taskstore.LostRaceError
		if errors.As(err, &lost) {
			detail.Owner = lost.Owner
		}
		var adapter *taskstore.AdapterError
		if errors.As(err, &adapter) {
			detail.Category = adapter.Category
		}
		// Nothing is left to report to when stderr itself fails.
		_ = writeJSON(a.stderr, map[string]errorDetail{"error": detail})
		return exit
	}
	fmt.Fprintf(a.stderr, "taskstore: %s\n", safeText(err.Error()))
	if code == "usage" {
		fmt.Fprintln(a.stderr, "Run 'taskstore help' for usage.")
	}
	return exit
}

func (a *app) printCapabilities(caps taskstore.Capabilities) error {
	if a.json {
		return writeJSON(a.stdout, caps)
	}
	// Going through the json tags keeps this table complete when a capability
	// is added to the library.
	data, err := json.Marshal(caps)
	if err != nil {
		return err
	}
	var fields map[string]any
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	rows := [][]string{{"CAPABILITY", "SUPPORTED"}}
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		rows = append(rows, []string{name, fmt.Sprint(fields[name])})
	}
	return writeRows(a.stdout, rows)
}

func (a *app) printTasks(tasks []taskstore.Task) error {
	if a.json {
		return writeJSON(a.stdout, nonNil(tasks))
	}
	rows := [][]string{{"ID", "STATUS", "PRI", "ASSIGNEE", "TITLE"}}
	for _, t := range tasks {
		rows = append(rows, []string{cell(t.ID), cell(string(t.Status)), strconv.Itoa(t.Priority), cell(t.Assignee), cell(t.Title)})
	}
	return writeRows(a.stdout, rows)
}

// printTask prints the task a write returned: one JSON object, or a one-row
// table.
func (a *app) printTask(task taskstore.Task) error {
	if a.json {
		return writeJSON(a.stdout, task)
	}
	return a.printTasks([]taskstore.Task{task})
}

// printTaskDetail prints every populated field of one task.
func (a *app) printTaskDetail(task taskstore.Task) error {
	if a.json {
		return writeJSON(a.stdout, task)
	}
	var blockedBy []string
	for _, dep := range task.BlockedBy {
		blockedBy = append(blockedBy, dep.ID)
	}
	rows := [][]string{{"ID:", cell(task.ID)}}
	add := func(name, value string) {
		if value != "" {
			rows = append(rows, []string{name, cell(value)})
		}
	}
	add("Title:", task.Title)
	add("Status:", string(task.Status))
	add("Type:", task.Type)
	add("Priority:", strconv.Itoa(task.Priority))
	add("Assignee:", task.Assignee)
	add("Owner:", task.Owner)
	add("Labels:", strings.Join(task.Labels, ", "))
	add("Blocked by:", strings.Join(blockedBy, ", "))
	add("Deferred until:", formatTime(task.DeferUntil))
	add("Created:", formatTime(task.CreatedAt))
	add("Updated:", formatTime(task.UpdatedAt))
	add("Closed:", formatTime(task.ClosedAt))
	add("Close reason:", task.CloseReason)
	for _, key := range slices.Sorted(maps.Keys(task.Metadata)) {
		add("Metadata:", key+"="+task.Metadata[key])
	}
	if err := writeRows(a.stdout, rows); err != nil {
		return err
	}
	sections := [][2]string{
		{"Description", task.Description},
		{"Design", task.Design},
		{"Notes", task.Notes},
		{"Acceptance criteria", task.AcceptanceCriteria},
	}
	for _, section := range sections {
		if section[1] == "" {
			continue
		}
		if _, err := fmt.Fprintf(a.stdout, "\n%s:\n%s\n", section[0], safeText(section[1])); err != nil {
			return err
		}
	}
	return nil
}

func (a *app) printComments(comments []taskstore.Comment) error {
	if a.json {
		return writeJSON(a.stdout, nonNil(comments))
	}
	for i, c := range comments {
		separator := ""
		if i > 0 {
			separator = "\n"
		}
		header := cell(c.Author)
		if c.CreatedAt != nil {
			header += " " + formatTime(c.CreatedAt)
		}
		if _, err := fmt.Fprintf(a.stdout, "%s%s\n%s\n", separator, header, safeText(c.Body)); err != nil {
			return err
		}
	}
	return nil
}

func (a *app) printDependencies(deps []taskstore.DependencyRef) error {
	if a.json {
		return writeJSON(a.stdout, nonNil(deps))
	}
	rows := [][]string{{"ID", "TYPE", "TITLE"}}
	for _, dep := range deps {
		rows = append(rows, []string{cell(dep.ID), cell(dep.Type), cell(dep.Title)})
	}
	return writeRows(a.stdout, rows)
}

func (a *app) printMetadata(id, key, value string) error {
	if a.json {
		return writeJSON(a.stdout, struct {
			// ID is the task the key was read from.
			ID string `json:"id"`
			// Key is the metadata key.
			Key string `json:"key"`
			// Value is empty when the key is unset.
			Value string `json:"value"`
		}{id, key, value})
	}
	_, err := fmt.Fprintln(a.stdout, safeText(value))
	return err
}

func (a *app) printRevision(token string) error {
	if a.json {
		return writeJSON(a.stdout, map[string]string{"revision": token})
	}
	_, err := fmt.Fprintln(a.stdout, safeText(token))
	return err
}

// printDone acknowledges a write that returns no value.
func (a *app) printDone(what, id string) error {
	if a.json {
		return writeJSON(a.stdout, struct {
			// OK is always true; failures are reported on stderr instead.
			OK bool `json:"ok"`
			// ID is the task that was written.
			ID string `json:"id"`
		}{true, id})
	}
	_, err := fmt.Fprintf(a.stdout, "%s %s\n", what, cell(id))
	return err
}

// writeJSON writes v as one line of JSON.
func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	return enc.Encode(v)
}

// nonNil makes an empty result encode as [] rather than null.
func nonNil[T any](items []T) []T {
	if items == nil {
		return []T{}
	}
	return items
}

// writeRows writes rows as aligned columns.
func writeRows(w io.Writer, rows [][]string) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	for _, row := range rows {
		if _, err := fmt.Fprintln(tw, strings.Join(row, "\t")); err != nil {
			return err
		}
	}
	return tw.Flush()
}

// cell makes a tracker value safe for one table cell: control characters,
// which could break the row or drive the terminal, become spaces, and an empty
// value becomes "-" so every row keeps the same number of fields.
func cell(s string) string {
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, s)
	if strings.TrimSpace(s) == "" {
		return "-"
	}
	return s
}

// safeText drops control characters other than newline and tab from multi-line
// text, so a task body cannot send escape sequences to the terminal.
func safeText(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) && r != '\n' && r != '\t' {
			return -1
		}
		return r
	}, s)
}

func formatTime(t *time.Time) string {
	if t == nil {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}
