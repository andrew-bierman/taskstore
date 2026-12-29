package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/andrew-bierman/taskstore"
)

// action runs one parsed subcommand against an open store.
type action func(ctx context.Context, store taskstore.TaskStore) error

// command describes one subcommand. parse reads its arguments and returns the
// action to run; it must not touch a store.
type command struct {
	name     string
	synopsis string
	summary  string
	parse    func(a *app, fs *flag.FlagSet, args []string) (action, error)
}

var commands = []command{
	{"caps", "caps", "Show which optional features the adapter supports.", parseCaps},
	{"list", "list [flags]", "List tasks.", parseList},
	{"ready", "ready [flags]", "List unblocked, actionable tasks.", parseReady},
	{"get", "get <id>", "Show one task.", parseGet},
	{"create", "create -title <title> [flags]", "Create a task.", parseCreate},
	{"update", "update <id> [flags]", "Change the fields whose flags are passed.", parseUpdate},
	{"claim", "claim <id>", "Claim a task for the configured actor.", parseClaim},
	{"release", "release <id>", "Give up the actor's claim on a task.", parseRelease},
	{"heartbeat", "heartbeat <id>", "Verify or renew the actor's claim on a task.", parseHeartbeat},
	{"close", "close <id> [flags]", "Close a task.", parseClose},
	{"comment", "comment <id> <body|->", "Add a comment; - reads the body from stdin.", parseComment},
	{"comments", "comments <id>", "List the comments on a task.", parseComments},
	{"label", "label add|rm <id> <label>", "Add or remove a label.", parseLabel},
	{"dep", "dep add|rm <id> <dep> | dep list <id>", "Add, remove, or list the tasks a task depends on.", parseDep},
	{"meta", "meta get <id> <key> | meta set <id> <key> <value>", "Read or write one metadata key.", parseMeta},
	{"revision", "revision", "Print the store revision token.", parseRevision},
}

func findCommand(name string) (command, bool) {
	i := slices.IndexFunc(commands, func(c command) bool { return c.name == name })
	if i < 0 {
		return command{}, false
	}
	return commands[i], true
}

func parseCaps(a *app, fs *flag.FlagSet, args []string) (action, error) {
	if _, err := parseExact(fs, args); err != nil {
		return nil, err
	}
	return func(ctx context.Context, store taskstore.TaskStore) error {
		caps, err := store.Capabilities(ctx)
		if err != nil {
			return err
		}
		return a.printCapabilities(caps)
	}, nil
}

func parseList(a *app, fs *flag.FlagSet, args []string) (action, error) {
	query, err := parseQuery(fs, args)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, store taskstore.TaskStore) error {
		tasks, err := store.List(ctx, query)
		if err != nil {
			return err
		}
		return a.printTasks(tasks)
	}, nil
}

func parseReady(a *app, fs *flag.FlagSet, args []string) (action, error) {
	query, err := parseQuery(fs, args)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, store taskstore.TaskStore) error {
		tasks, err := store.Ready(ctx, query)
		if err != nil {
			return err
		}
		return a.printTasks(tasks)
	}, nil
}

// parseQuery parses the filters shared by list and ready.
func parseQuery(fs *flag.FlagSet, args []string) (taskstore.ListQuery, error) {
	var query taskstore.ListQuery
	var statuses stringList
	fs.Var(&statuses, "status", "only tasks with this `status` (repeatable, any may match)")
	fs.Var((*stringList)(&query.Labels), "label", "only tasks with this `label` (repeatable, all must match)")
	fs.Var((*stringList)(&query.IDs), "id", "only the task with this `id` (repeatable)")
	fs.Var((*keyValues)(&query.Metadata), "meta", "only tasks with this metadata `key=value` (repeatable, all must match)")
	fs.BoolVar(&query.IncludeClosed, "all", false, "include closed tasks")
	fs.BoolVar(&query.IncludeComments, "comments", false, "load comments (shown with -json)")
	fs.IntVar(&query.Limit, "limit", 0, "maximum `number` of tasks (0 means no limit)")
	if _, err := parseExact(fs, args); err != nil {
		return taskstore.ListQuery{}, err
	}
	if query.Limit < 0 {
		return taskstore.ListQuery{}, usageErrorf("-limit must not be negative")
	}
	for _, s := range statuses {
		query.Statuses = append(query.Statuses, taskstore.Status(s))
	}
	return query, nil
}

func parseGet(a *app, fs *flag.FlagSet, args []string) (action, error) {
	pos, err := parseExact(fs, args, "id")
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, store taskstore.TaskStore) error {
		task, err := store.Get(ctx, pos[0])
		if err != nil {
			return err
		}
		return a.printTaskDetail(task)
	}, nil
}

func parseCreate(a *app, fs *flag.FlagSet, args []string) (action, error) {
	var input taskstore.CreateInput
	var priority int
	fs.StringVar(&input.Title, "title", "", "task `title` (required)")
	fs.StringVar(&input.Description, "description", "", "task description `text`")
	fs.StringVar(&input.Type, "type", "", "task `type`, such as task or bug")
	fs.IntVar(&priority, "priority", 0, "task priority `number` (default: chosen by the tracker)")
	fs.StringVar(&input.Assignee, "assignee", "", "initial assignee `name`")
	fs.Var((*stringList)(&input.Labels), "label", "initial `label` (repeatable)")
	fs.Var((*keyValues)(&input.Metadata), "meta", "initial metadata `key=value` (repeatable)")
	if _, err := parseExact(fs, args); err != nil {
		return nil, err
	}
	if strings.TrimSpace(input.Title) == "" {
		return nil, usageErrorf("-title is required")
	}
	if passedFlags(fs)["priority"] {
		input.Priority = &priority
	}
	return func(ctx context.Context, store taskstore.TaskStore) error {
		task, err := store.Create(ctx, input)
		if err != nil {
			return err
		}
		return a.printTask(task)
	}, nil
}

func parseUpdate(a *app, fs *flag.FlagSet, args []string) (action, error) {
	var title, description, status, assignee string
	var priority int
	var deferUntil time.Time
	var input taskstore.UpdateInput
	fs.StringVar(&title, "title", "", "new `title`")
	fs.StringVar(&description, "description", "", "new description `text`")
	fs.StringVar(&status, "status", "", "new `status`")
	fs.IntVar(&priority, "priority", 0, "new priority `number`")
	fs.StringVar(&assignee, "assignee", "", "new assignee `name`; an empty value clears it where supported")
	fs.Func("defer-until", "defer until this RFC 3339 `time`", func(s string) error {
		t, err := time.Parse(time.RFC3339, s)
		if err != nil {
			return errors.New("want an RFC 3339 time such as 2030-01-02T15:04:05Z")
		}
		deferUntil = t.UTC()
		return nil
	})
	fs.BoolVar(&input.ClearDefer, "clear-defer", false, "clear the defer time")
	pos, err := parseExact(fs, args, "id")
	if err != nil {
		return nil, err
	}

	passed := passedFlags(fs)
	if passed["title"] {
		input.Title = &title
	}
	if passed["description"] {
		input.Description = &description
	}
	if passed["status"] {
		s := taskstore.Status(status)
		input.Status = &s
	}
	if passed["priority"] {
		input.Priority = &priority
	}
	if passed["assignee"] {
		input.Assignee = &assignee
	}
	if passed["defer-until"] {
		input.DeferUntil = &deferUntil
	}
	if input.ClearDefer && input.DeferUntil != nil {
		return nil, usageErrorf("-defer-until and -clear-defer cannot be combined")
	}
	if input == (taskstore.UpdateInput{}) {
		return nil, usageErrorf("nothing to update; pass at least one field flag")
	}
	return func(ctx context.Context, store taskstore.TaskStore) error {
		task, err := store.Update(ctx, pos[0], input)
		if err != nil {
			return err
		}
		return a.printTask(task)
	}, nil
}

func parseClaim(a *app, fs *flag.FlagSet, args []string) (action, error) {
	pos, err := parseExact(fs, args, "id")
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, store taskstore.TaskStore) error {
		task, err := store.Claim(ctx, pos[0])
		if err != nil {
			return err
		}
		return a.printTask(task)
	}, nil
}

func parseRelease(a *app, fs *flag.FlagSet, args []string) (action, error) {
	pos, err := parseExact(fs, args, "id")
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, store taskstore.TaskStore) error {
		if err := store.Release(ctx, pos[0]); err != nil {
			return err
		}
		return a.printDone("released", pos[0])
	}, nil
}

func parseHeartbeat(a *app, fs *flag.FlagSet, args []string) (action, error) {
	pos, err := parseExact(fs, args, "id")
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, store taskstore.TaskStore) error {
		if err := store.Heartbeat(ctx, pos[0]); err != nil {
			return err
		}
		return a.printDone("claim held on", pos[0])
	}, nil
}

func parseClose(a *app, fs *flag.FlagSet, args []string) (action, error) {
	var input taskstore.CloseInput
	fs.StringVar(&input.Reason, "reason", "", "close reason `text`")
	fs.StringVar(&input.IfAssignee, "if-assignee", "", "fail with a lost race unless this `name` is the assignee")
	fs.BoolVar(&input.Force, "force", false, "bypass tracker close guards where supported")
	pos, err := parseExact(fs, args, "id")
	if err != nil {
		return nil, err
	}
	// An empty guard means "no guard" to the library, so an unset shell
	// variable would silently drop it.
	if passedFlags(fs)["if-assignee"] && strings.TrimSpace(input.IfAssignee) == "" {
		return nil, usageErrorf("-if-assignee must not be blank")
	}
	return func(ctx context.Context, store taskstore.TaskStore) error {
		if err := store.Close(ctx, pos[0], input); err != nil {
			return err
		}
		return a.printDone("closed", pos[0])
	}, nil
}

func parseComment(a *app, fs *flag.FlagSet, args []string) (action, error) {
	pos, err := parseExact(fs, args, "id", "body")
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, store taskstore.TaskStore) error {
		body := pos[1]
		if body == "-" {
			data, err := readAll(ctx, a.stdin)
			if err != nil {
				return fmt.Errorf("read comment from stdin: %w", err)
			}
			body = strings.TrimRight(string(data), "\r\n")
			if strings.TrimSpace(body) == "" {
				return usageErrorf("comment read from stdin is blank")
			}
		}
		if err := store.AddComment(ctx, pos[0], body); err != nil {
			return err
		}
		return a.printDone("commented on", pos[0])
	}, nil
}

func parseComments(a *app, fs *flag.FlagSet, args []string) (action, error) {
	pos, err := parseExact(fs, args, "id")
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, store taskstore.TaskStore) error {
		comments, err := store.Comments(ctx, pos[0])
		if err != nil {
			return err
		}
		return a.printComments(comments)
	}, nil
}

func parseLabel(a *app, fs *flag.FlagSet, args []string) (action, error) {
	verb, rest, err := parseVerb(fs, args, "add", "rm")
	if err != nil {
		return nil, err
	}
	pos, err := exactArgs(rest, "id", "label")
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, store taskstore.TaskStore) error {
		if verb == "rm" {
			if err := store.RemoveLabel(ctx, pos[0], pos[1]); err != nil {
				return err
			}
			return a.printDone("removed label from", pos[0])
		}
		if err := store.AddLabel(ctx, pos[0], pos[1]); err != nil {
			return err
		}
		return a.printDone("added label to", pos[0])
	}, nil
}

func parseDep(a *app, fs *flag.FlagSet, args []string) (action, error) {
	verb, rest, err := parseVerb(fs, args, "add", "rm", "list")
	if err != nil {
		return nil, err
	}
	names := []string{"id", "dep"}
	if verb == "list" {
		names = names[:1]
	}
	pos, err := exactArgs(rest, names...)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, store taskstore.TaskStore) error {
		switch verb {
		case "add":
			if err := store.AddDependency(ctx, pos[0], pos[1]); err != nil {
				return err
			}
			return a.printDone("added dependency to", pos[0])
		case "rm":
			if err := store.RemoveDependency(ctx, pos[0], pos[1]); err != nil {
				return err
			}
			return a.printDone("removed dependency from", pos[0])
		default:
			deps, err := store.Dependencies(ctx, pos[0])
			if err != nil {
				return err
			}
			return a.printDependencies(deps)
		}
	}, nil
}

func parseMeta(a *app, fs *flag.FlagSet, args []string) (action, error) {
	verb, rest, err := parseVerb(fs, args, "get", "set")
	if err != nil {
		return nil, err
	}
	names := []string{"id", "key", "value"}
	if verb == "get" {
		names = names[:2]
	}
	pos, err := exactArgs(rest, names...)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, store taskstore.TaskStore) error {
		if verb == "set" {
			if err := store.SetMetadata(ctx, pos[0], pos[1], pos[2]); err != nil {
				return err
			}
			return a.printDone("set metadata on", pos[0])
		}
		value, err := store.GetMetadata(ctx, pos[0], pos[1])
		if err != nil {
			return err
		}
		return a.printMetadata(pos[0], pos[1], value)
	}, nil
}

func parseRevision(a *app, fs *flag.FlagSet, args []string) (action, error) {
	if _, err := parseExact(fs, args); err != nil {
		return nil, err
	}
	return func(ctx context.Context, store taskstore.TaskStore) error {
		revisioner, ok := store.(taskstore.Revisioner)
		if !ok {
			return fmt.Errorf("%w: adapter does not report a store revision", taskstore.ErrUnsupported)
		}
		token, err := revisioner.Revision(ctx)
		if err != nil {
			return err
		}
		return a.printRevision(token)
	}, nil
}

// parseInterspersed parses fs from args and returns the positional arguments.
// Unlike flag.FlagSet.Parse it accepts flags after positionals ("close T-1
// -force"); everything after "--" is positional.
func parseInterspersed(fs *flag.FlagSet, args []string) ([]string, error) {
	var positional []string
	for {
		if err := fs.Parse(args); err != nil {
			return nil, err
		}
		rest := fs.Args()
		if len(rest) == 0 {
			return positional, nil
		}
		if consumed := len(args) - len(rest); consumed > 0 && args[consumed-1] == "--" {
			return append(positional, rest...), nil
		}
		positional = append(positional, rest[0])
		args = rest[1:]
	}
}

// parseExact parses flags and requires exactly the named positionals.
func parseExact(fs *flag.FlagSet, args []string, names ...string) ([]string, error) {
	positional, err := parseInterspersed(fs, args)
	if err != nil {
		return nil, err
	}
	return exactArgs(positional, names...)
}

// parseVerb parses flags and splits off a leading verb such as add or rm.
func parseVerb(fs *flag.FlagSet, args []string, verbs ...string) (string, []string, error) {
	positional, err := parseInterspersed(fs, args)
	if err != nil {
		return "", nil, err
	}
	want := strings.Join(verbs, "|")
	if len(positional) == 0 {
		return "", nil, usageErrorf("%s: missing %s", fs.Name(), want)
	}
	if !slices.Contains(verbs, positional[0]) {
		return "", nil, usageErrorf("%s: unknown action %q, want %s", fs.Name(), positional[0], want)
	}
	return positional[0], positional[1:], nil
}

// exactArgs requires one argument per name. Only a "value" may be blank: a
// blank id or label is almost always an unset shell variable.
func exactArgs(args []string, names ...string) ([]string, error) {
	if len(args) < len(names) {
		return nil, usageErrorf("missing <%s>", names[len(args)])
	}
	if len(args) > len(names) {
		return nil, usageErrorf("unexpected argument %q", args[len(names)])
	}
	for i, name := range names {
		if name != "value" && strings.TrimSpace(args[i]) == "" {
			return nil, usageErrorf("<%s> must not be blank", name)
		}
	}
	return args, nil
}

// readAll reads r to the end but returns early when ctx is done, because the
// signal handler would otherwise leave Ctrl-C without effect on a blocked read.
func readAll(ctx context.Context, r io.Reader) ([]byte, error) {
	type result struct {
		data []byte
		err  error
	}
	done := make(chan result, 1)
	go func() {
		data, err := io.ReadAll(r)
		done <- result{data, err}
	}()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-done:
		return res.data, res.err
	}
}

// stringList is a repeatable string flag.
type stringList []string

func (l *stringList) String() string { return strings.Join(*l, ",") }

func (l *stringList) Set(s string) error {
	if strings.TrimSpace(s) == "" {
		return errors.New("must not be blank")
	}
	*l = append(*l, s)
	return nil
}

// keyValues is a repeatable key=value flag.
type keyValues map[string]string

func (kv *keyValues) String() string {
	if len(*kv) == 0 {
		return ""
	}
	return fmt.Sprint(map[string]string(*kv))
}

func (kv *keyValues) Set(s string) error {
	key, value, ok := strings.Cut(s, "=")
	if !ok || strings.TrimSpace(key) == "" {
		return errors.New("want key=value")
	}
	if *kv == nil {
		*kv = make(keyValues)
	}
	(*kv)[key] = value
	return nil
}
